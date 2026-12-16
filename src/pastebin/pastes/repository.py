from collections.abc import Sequence

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.pastes.models import Paste


class PasteRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_active(self, public_id: str) -> Paste | None:
        stmt = select(Paste).where(
            Paste.public_id == public_id,
            or_(Paste.expires_at.is_(None), Paste.expires_at > func.now()),
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_access_info(self, public_id: str) -> tuple[str, int] | None:
        """Lightweight authoritative (visibility, owner_id) for cache-hit re-authorization.

        Deliberately does not fetch content: the cache exists to avoid the large transfer.
        """
        stmt = select(Paste.visibility, Paste.owner_id).where(
            Paste.public_id == public_id,
            or_(Paste.expires_at.is_(None), Paste.expires_at > func.now()),
        )
        row = (await self.session.execute(stmt)).one_or_none()
        return (row.visibility, row.owner_id) if row is not None else None

    async def get_active_for_update(self, public_id: str) -> Paste | None:
        stmt = (
            select(Paste)
            .where(
                Paste.public_id == public_id,
                or_(Paste.expires_at.is_(None), Paste.expires_at > func.now()),
            )
            .with_for_update()
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def add(self, paste: Paste) -> None:
        self.session.add(paste)
        await self.session.flush()

    async def delete(self, paste: Paste) -> None:
        await self.session.delete(paste)

    async def list_public(self, offset: int, limit: int) -> tuple[Sequence[Paste], int]:
        active_public = (
            Paste.visibility == "public",
            or_(Paste.expires_at.is_(None), Paste.expires_at > func.now()),
        )
        count_stmt = select(func.count()).select_from(Paste).where(*active_public)
        total = (await self.session.execute(count_stmt)).scalar_one()
        items_stmt = (
            select(Paste)
            .where(*active_public)
            .order_by(Paste.created_at.desc(), Paste.id.desc())
            .offset(offset)
            .limit(limit)
        )
        items = (await self.session.execute(items_stmt)).scalars().all()
        return items, total

    async def list_by_owner(
        self, owner_id: int, offset: int, limit: int, q: str | None
    ) -> tuple[Sequence[Paste], int]:
        conditions = [
            Paste.owner_id == owner_id,
            or_(Paste.expires_at.is_(None), Paste.expires_at > func.now()),
        ]
        if q:
            escaped = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            conditions.append(Paste.title.ilike(f"%{escaped}%", escape="\\"))
        count_stmt = select(func.count()).select_from(Paste).where(*conditions)
        total = (await self.session.execute(count_stmt)).scalar_one()
        items_stmt = (
            select(Paste)
            .where(*conditions)
            .order_by(Paste.created_at.desc(), Paste.id.desc())
            .offset(offset)
            .limit(limit)
        )
        items = (await self.session.execute(items_stmt)).scalars().all()
        return items, total
