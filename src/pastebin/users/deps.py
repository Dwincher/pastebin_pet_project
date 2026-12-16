import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.deps import client_ip, get_rate_limiter
from pastebin.core.errors import NotAuthenticatedError
from pastebin.core.ratelimit import RateLimiter
from pastebin.core.security import decode_access_token
from pastebin.db.session import get_session
from pastebin.users.models import User
from pastebin.users.repository import UserRepository

_bearer = HTTPBearer(auto_error=False)


async def register_rate_limit(
    request: Request, limiter: RateLimiter = Depends(get_rate_limiter)
) -> None:
    await limiter.hit("register", client_ip(request), limit=5, window_seconds=3600)


async def login_rate_limit(
    request: Request, limiter: RateLimiter = Depends(get_rate_limiter)
) -> None:
    await limiter.hit("login", client_ip(request), limit=10, window_seconds=60)


async def _resolve_user(token: str, request: Request, session: AsyncSession) -> User:
    try:
        user_id = decode_access_token(
            token, request.app.state.settings.jwt_secret.get_secret_value()
        )
    except (jwt.PyJWTError, ValueError, KeyError):
        raise NotAuthenticatedError from None
    user = await UserRepository(session).get_by_id(user_id)
    if user is None:
        raise NotAuthenticatedError
    # End the read transaction so services can open their explicit write transaction.
    await session.commit()
    return user


async def get_current_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    session: AsyncSession = Depends(get_session),
) -> User:
    if credentials is None:
        raise NotAuthenticatedError
    return await _resolve_user(credentials.credentials, request, session)


async def get_optional_user(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    session: AsyncSession = Depends(get_session),
) -> User | None:
    if credentials is None:
        return None
    return await _resolve_user(credentials.credentials, request, session)
