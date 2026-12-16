import structlog
from fastapi import APIRouter, BackgroundTasks, Depends, Query, Request, Response

from pastebin.core.openapi import COMMON_ERROR_RESPONSES
from pastebin.core.schemas import PaginatedResponse, PaginationParams
from pastebin.pastes.deps import (
    create_rate_limit,
    get_paste_service,
    read_rate_limit,
    write_rate_limit,
)
from pastebin.pastes.events import emit_view_event
from pastebin.pastes.schemas import PasteCreate, PasteRead, PasteSummary, PasteUpdate
from pastebin.pastes.service import PasteService
from pastebin.users.deps import get_current_user, get_optional_user
from pastebin.users.models import User

router = APIRouter(prefix="/pastes", tags=["pastes"], responses=COMMON_ERROR_RESPONSES)
user_pastes_router = APIRouter(
    prefix="/users/me", tags=["pastes"], responses=COMMON_ERROR_RESPONSES
)


@router.post(
    "", status_code=201, response_model=PasteRead, dependencies=[Depends(create_rate_limit)]
)
async def create_paste(
    data: PasteCreate,
    response: Response,
    user: User = Depends(get_current_user),
    service: PasteService = Depends(get_paste_service),
) -> PasteRead:
    dto = await service.create(data, owner_id=user.id)
    response.headers["Location"] = f"/api/v1/pastes/{dto.public_id}"
    return dto


@router.get(
    "",
    response_model=PaginatedResponse[PasteSummary],
    dependencies=[Depends(read_rate_limit)],
)
async def list_public_pastes(
    pagination: PaginationParams = Depends(),
    service: PasteService = Depends(get_paste_service),
) -> PaginatedResponse[PasteSummary]:
    return await service.list_public(pagination.page, pagination.page_size)


@router.get("/{public_id}", response_model=PasteRead, dependencies=[Depends(read_rate_limit)])
async def get_paste(
    public_id: str,
    request: Request,
    background_tasks: BackgroundTasks,
    user: User | None = Depends(get_optional_user),
    service: PasteService = Depends(get_paste_service),
) -> PasteRead:
    dto = await service.get(public_id, viewer_id=user.id if user else None)
    background_tasks.add_task(
        emit_view_event,
        request.app.state.event_producer,
        public_id,
        user.id if user else None,
        structlog.contextvars.get_contextvars().get("request_id"),
    )
    return dto


@router.patch("/{public_id}", response_model=PasteRead, dependencies=[Depends(write_rate_limit)])
async def update_paste(
    public_id: str,
    data: PasteUpdate,
    user: User = Depends(get_current_user),
    service: PasteService = Depends(get_paste_service),
) -> PasteRead:
    return await service.update(public_id, data, viewer_id=user.id)


@router.delete("/{public_id}", status_code=204, dependencies=[Depends(write_rate_limit)])
async def delete_paste(
    public_id: str,
    user: User = Depends(get_current_user),
    service: PasteService = Depends(get_paste_service),
) -> Response:
    await service.delete(public_id, viewer_id=user.id)
    return Response(status_code=204)


@user_pastes_router.get(
    "/pastes",
    response_model=PaginatedResponse[PasteSummary],
    dependencies=[Depends(read_rate_limit)],
)
async def list_my_pastes(
    pagination: PaginationParams = Depends(),
    q: str | None = Query(default=None, max_length=200),
    user: User = Depends(get_current_user),
    service: PasteService = Depends(get_paste_service),
) -> PaginatedResponse[PasteSummary]:
    return await service.list_by_owner(user.id, pagination.page, pagination.page_size, q)
