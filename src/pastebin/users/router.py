from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.openapi import COMMON_ERROR_RESPONSES
from pastebin.db.session import get_session
from pastebin.users.deps import get_current_user, login_rate_limit, register_rate_limit
from pastebin.users.models import User
from pastebin.users.repository import UserRepository
from pastebin.users.schemas import TokenResponse, UserLogin, UserRead, UserRegister
from pastebin.users.service import UserService

auth_router = APIRouter(prefix="/auth", tags=["auth"], responses=COMMON_ERROR_RESPONSES)
users_router = APIRouter(prefix="/users", tags=["users"], responses=COMMON_ERROR_RESPONSES)


def get_user_service(request: Request, session: AsyncSession = Depends(get_session)) -> UserService:
    return UserService(
        session=session,
        repository=UserRepository(session),
        settings=request.app.state.settings,
    )


@auth_router.post(
    "/register",
    status_code=201,
    response_model=UserRead,
    dependencies=[Depends(register_rate_limit)],
)
async def register(data: UserRegister, service: UserService = Depends(get_user_service)) -> User:
    return await service.register(data)


@auth_router.post("/login", response_model=TokenResponse, dependencies=[Depends(login_rate_limit)])
async def login(data: UserLogin, service: UserService = Depends(get_user_service)) -> TokenResponse:
    return await service.login(data)


@users_router.get("/me", response_model=UserRead)
async def me(user: User = Depends(get_current_user)) -> User:
    return user
