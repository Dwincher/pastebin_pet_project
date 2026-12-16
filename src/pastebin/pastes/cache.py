import json
import secrets
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from pastebin.core.logging import get_logger

logger = get_logger(__name__)


def cache_ttl_seconds(
    expires_at: datetime | None, now: datetime, base_ttl: int, jitter: int
) -> int:
    """TTL never outlives the paste; jitter avoids synchronized expiry of hot keys."""
    ttl = base_ttl + (secrets.randbelow(jitter + 1) if jitter > 0 else 0)
    if expires_at is not None:
        ttl = min(ttl, int((expires_at - now).total_seconds()))
    return max(ttl, 0)


class PasteCache:
    def __init__(self, redis: Redis, ttl_seconds: int, jitter_seconds: int) -> None:
        self.redis = redis
        self.ttl_seconds = ttl_seconds
        self.jitter_seconds = jitter_seconds

    @staticmethod
    def key(public_id: str) -> str:
        return f"paste:{public_id}"

    async def get(self, public_id: str) -> dict[str, Any] | None:
        try:
            raw = await self.redis.get(self.key(public_id))
        except RedisError:
            logger.warning("cache_get_failed", public_id=public_id)
            return None
        if raw is None:
            return None
        try:
            data: dict[str, Any] = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return data

    async def set(
        self, public_id: str, payload: dict[str, Any], expires_at: datetime | None
    ) -> None:
        ttl = cache_ttl_seconds(
            expires_at, datetime.now(UTC), self.ttl_seconds, self.jitter_seconds
        )
        if ttl <= 0:
            return
        try:
            await self.redis.set(self.key(public_id), json.dumps(payload), ex=ttl)
        except RedisError:
            logger.warning("cache_set_failed", public_id=public_id)

    async def delete(self, public_id: str) -> None:
        try:
            await self.redis.delete(self.key(public_id))
        except RedisError:
            logger.warning("cache_delete_failed", public_id=public_id)
