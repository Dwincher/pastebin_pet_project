import time

from redis.asyncio import Redis
from redis.exceptions import RedisError

from pastebin.core.errors import RateLimitedError
from pastebin.core.logging import get_logger

logger = get_logger(__name__)

# Atomic INCR + EXPIRE: without Lua a crash between the two commands would leave
# a counter key without TTL forever.
_FIXED_WINDOW_LUA = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
"""


class RateLimiter:
    def __init__(self, redis: Redis) -> None:
        self.redis = redis
        self._script = redis.register_script(_FIXED_WINDOW_LUA)

    async def hit(self, scope: str, identity: str, limit: int, window_seconds: int) -> None:
        window = int(time.time()) // window_seconds
        key = f"rl:{scope}:{identity}:{window}"
        try:
            count = await self._script(keys=[key], args=[window_seconds])
        except RedisError:
            # Fail-open: availability over strictness; the outage is logged.
            logger.warning("rate_limit_unavailable", scope=scope, identity=identity)
            return
        if int(count) > limit:
            retry_after = window_seconds - (int(time.time()) % window_seconds)
            raise RateLimitedError(retry_after=max(1, retry_after))
