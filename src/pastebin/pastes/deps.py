from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.deps import client_ip, get_rate_limiter
from pastebin.core.ratelimit import RateLimiter
from pastebin.db.session import get_session
from pastebin.pastes.repository import PasteRepository
from pastebin.pastes.service import PasteService
from pastebin.users.deps import get_current_user
from pastebin.users.models import User


async def create_rate_limit(
    request: Request,
    user: User = Depends(get_current_user),
    limiter: RateLimiter = Depends(get_rate_limiter),
) -> None:
    await limiter.hit("create", str(user.id), limit=30, window_seconds=60)


async def write_rate_limit(
    request: Request,
    user: User = Depends(get_current_user),
    limiter: RateLimiter = Depends(get_rate_limiter),
) -> None:
    await limiter.hit("write", str(user.id), limit=60, window_seconds=60)


async def read_rate_limit(
    request: Request, limiter: RateLimiter = Depends(get_rate_limiter)
) -> None:
    await limiter.hit("read", client_ip(request), limit=120, window_seconds=60)


def get_paste_service(
    request: Request, session: AsyncSession = Depends(get_session)
) -> PasteService:
    return PasteService(
        session=session,
        repository=PasteRepository(session),
        cache=request.app.state.paste_cache,
        settings=request.app.state.settings,
    )
