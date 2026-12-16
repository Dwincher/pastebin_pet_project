from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import APIRouter, FastAPI
from redis.asyncio import Redis

from pastebin.analytics.router import router as stats_router
from pastebin.core.config import Settings, get_settings
from pastebin.core.errors import register_error_handlers
from pastebin.core.logging import configure_logging
from pastebin.core.middleware import (
    BodySizeLimitMiddleware,
    RequestIDMiddleware,
    SecurityHeadersMiddleware,
)
from pastebin.core.ratelimit import RateLimiter
from pastebin.db.session import create_engine, create_session_factory
from pastebin.events.producer import EventProducer
from pastebin.health import router as health_router
from pastebin.pastes.cache import PasteCache
from pastebin.pastes.router import router as pastes_router
from pastebin.pastes.router import user_pastes_router
from pastebin.users.models import User  # noqa: F401  (registers users table for FK resolution)
from pastebin.users.router import auth_router, users_router


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved = settings if settings is not None else get_settings()
    configure_logging(resolved.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if len(resolved.jwt_secret.get_secret_value()) < 32:
            raise RuntimeError(
                "JWT_SECRET must be set to at least 32 characters (see .env.example)"
            )
        engine = create_engine(resolved)
        redis = Redis.from_url(resolved.redis_url, decode_responses=True)
        app.state.settings = resolved
        app.state.engine = engine
        app.state.session_factory = create_session_factory(engine)
        app.state.redis = redis
        app.state.rate_limiter = RateLimiter(redis)
        app.state.paste_cache = PasteCache(
            redis, resolved.cache_ttl_seconds, resolved.cache_ttl_jitter_seconds
        )
        app.state.event_producer = EventProducer(resolved.kafka_bootstrap_servers)
        try:
            yield
        finally:
            await app.state.event_producer.stop()
            await redis.aclose()
            await engine.dispose()

    app = FastAPI(title="Pastebin API", version="0.1.0", lifespan=lifespan)
    register_error_handlers(app)
    app.add_middleware(BodySizeLimitMiddleware, max_bytes=resolved.body_max_bytes)
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(RequestIDMiddleware)

    api = APIRouter(prefix="/api/v1")
    api.include_router(auth_router)
    api.include_router(users_router)
    api.include_router(pastes_router)
    api.include_router(user_pastes_router)
    api.include_router(stats_router)
    api.include_router(health_router)
    app.include_router(api)
    return app


app = create_app()
