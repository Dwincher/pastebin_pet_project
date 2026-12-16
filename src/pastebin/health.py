from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

router = APIRouter(tags=["health"])


@router.get("/health")
async def health(request: Request) -> JSONResponse:
    checks: dict[str, str] = {}

    try:
        async with request.app.state.session_factory() as session:
            await session.execute(text("SELECT 1"))
        checks["postgres"] = "ok"
    except SQLAlchemyError:
        checks["postgres"] = "unavailable"

    try:
        await request.app.state.redis.ping()
        checks["redis"] = "ok"
    except RedisError:
        checks["redis"] = "unavailable"

    db_ok = checks["postgres"] == "ok"
    payload: dict[str, Any] = {
        "status": "ok" if db_ok else "unavailable",
        "checks": checks,
        "degraded": db_ok and checks["redis"] != "ok",
    }
    return JSONResponse(status_code=200 if db_ok else 503, content=payload)
