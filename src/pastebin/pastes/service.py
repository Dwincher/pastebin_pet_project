from datetime import UTC, datetime

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.config import Settings
from pastebin.core.errors import ConflictError, NotFoundError, PermissionDeniedError
from pastebin.core.schemas import PaginatedResponse
from pastebin.db.errors import unique_violation_constraint
from pastebin.events.schemas import (
    PASTE_CREATED,
    PASTE_DELETED,
    PASTE_UPDATED,
    PasteCreatedPayload,
    PasteDeletedPayload,
    PasteUpdatedPayload,
    build_envelope,
)
from pastebin.outbox.repository import stage_event
from pastebin.pastes.access import can_read, can_write
from pastebin.pastes.cache import PasteCache
from pastebin.pastes.expiration import compute_expires_at
from pastebin.pastes.ids import generate_public_id
from pastebin.pastes.models import Paste
from pastebin.pastes.repository import PasteRepository
from pastebin.pastes.schemas import (
    PasteCreate,
    PasteRead,
    PasteSummary,
    PasteUpdate,
    Visibility,
)


class PasteNotFoundError(NotFoundError):
    code = "paste_not_found"
    message = "Paste not found."


class PasteService:
    def __init__(
        self,
        session: AsyncSession,
        repository: PasteRepository,
        cache: PasteCache,
        settings: Settings,
    ) -> None:
        self.session = session
        self.repository = repository
        self.cache = cache
        self.settings = settings

    async def create(self, data: PasteCreate, owner_id: int) -> PasteRead:
        expires_at = compute_expires_at(data.expires_in.value, datetime.now(UTC))
        for _ in range(self.settings.public_id_max_attempts):
            paste = Paste(
                public_id=generate_public_id(self.settings.public_id_length),
                owner_id=owner_id,
                title=data.title,
                content=data.content,
                language=data.language,
                visibility=data.visibility,
                expires_at=expires_at,
            )
            try:
                async with self.session.begin():
                    await self.repository.add(paste)
                    stage_event(
                        self.session,
                        build_envelope(
                            PASTE_CREATED,
                            paste.public_id,
                            PasteCreatedPayload(
                                public_id=paste.public_id,
                                owner_id=owner_id,
                                visibility=paste.visibility,
                                language=paste.language,
                                expires_at=paste.expires_at,
                                created_at=paste.created_at,
                                content_bytes=len(paste.content.encode("utf-8")),
                            ),
                        ),
                    )
            except IntegrityError as exc:
                if unique_violation_constraint(exc) == "pastes_public_id_key":
                    continue
                raise
            return PasteRead.model_validate(paste)
        raise ConflictError("Could not allocate a unique paste id, retry later.")

    async def get(self, public_id: str, viewer_id: int | None = None) -> PasteRead:
        cached = await self.cache.get(public_id)
        if cached is not None:
            # A stale entry must never bypass current access rules (visibility change,
            # deletion, expiry), so every hit is re-authorized against the database.
            # The check is a cheap indexed lookup without content; the cache still saves
            # the large content transfer. Private rows fall through to the DB path.
            access = await self.repository.get_access_info(public_id)
            if access is not None and access[0] != Visibility.PRIVATE:
                return PasteRead.model_validate(cached)
            await self.cache.delete(public_id)

        paste = await self.repository.get_active(public_id)
        if paste is None or not can_read(paste, viewer_id):
            raise PasteNotFoundError
        dto = PasteRead.model_validate(paste)
        if dto.visibility != Visibility.PRIVATE:
            await self.cache.set(public_id, dto.model_dump(mode="json"), paste.expires_at)
        return dto

    async def _get_writable(self, public_id: str, viewer_id: int | None) -> Paste:
        paste = await self.repository.get_active_for_update(public_id)
        if paste is None or not can_read(paste, viewer_id):
            raise PasteNotFoundError
        if not can_write(paste, viewer_id):
            raise PermissionDeniedError
        return paste

    async def update(
        self, public_id: str, data: PasteUpdate, viewer_id: int | None = None
    ) -> PasteRead:
        async with self.session.begin():
            paste = await self._get_writable(public_id, viewer_id)
            fields = data.model_dump(exclude_unset=True)
            if "expires_in" in fields:
                policy = fields.pop("expires_in")
                paste.expires_at = compute_expires_at(policy.value, datetime.now(UTC))
            changed = list(fields.keys())
            for field in ("title", "content", "language", "visibility"):
                if field in fields:
                    value = fields[field]
                    setattr(paste, field, "" if field == "title" and value is None else value)
            paste.updated_at = datetime.now(UTC)
            stage_event(
                self.session,
                build_envelope(
                    PASTE_UPDATED,
                    public_id,
                    PasteUpdatedPayload(
                        public_id=public_id,
                        changed_fields=sorted(changed),
                        updated_at=paste.updated_at,
                    ),
                ),
            )
        await self.cache.delete(public_id)
        return PasteRead.model_validate(paste)

    async def delete(self, public_id: str, viewer_id: int | None = None) -> None:
        async with self.session.begin():
            paste = await self._get_writable(public_id, viewer_id)
            stage_event(
                self.session,
                build_envelope(
                    PASTE_DELETED,
                    public_id,
                    PasteDeletedPayload(
                        public_id=public_id,
                        owner_id=paste.owner_id,
                        deleted_at=datetime.now(UTC),
                    ),
                ),
            )
            await self.repository.delete(paste)
        await self.cache.delete(public_id)

    async def list_public(self, page: int, page_size: int) -> PaginatedResponse[PasteSummary]:
        items, total = await self.repository.list_public(
            offset=(page - 1) * page_size, limit=page_size
        )
        return PaginatedResponse(
            items=[PasteSummary.model_validate(p) for p in items],
            page=page,
            page_size=page_size,
            total=total,
        )

    async def list_by_owner(
        self, owner_id: int, page: int, page_size: int, q: str | None
    ) -> PaginatedResponse[PasteSummary]:
        items, total = await self.repository.list_by_owner(
            owner_id=owner_id, offset=(page - 1) * page_size, limit=page_size, q=q
        )
        return PaginatedResponse(
            items=[PasteSummary.model_validate(p) for p in items],
            page=page,
            page_size=page_size,
            total=total,
        )
