import logging
import time
import uuid
from collections.abc import Callable

from fastapi import Depends
from redis.exceptions import RedisError

from app.auth.dependencies import CurrentUser, get_current_user
from app.config import get_settings
from app.exceptions import RateLimitExceededError
from app.redis_client import get_redis, rate_limit_key

logger = logging.getLogger(__name__)

# Atomic sliding-window check: returns {allowed (1/0), retry_after_seconds}
_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, 0, now_ms - window_ms)
local count = redis.call('ZCARD', key)
if count >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_ms = window_ms
    if oldest[2] then
        retry_ms = math.max(1000, window_ms - (now_ms - tonumber(oldest[2])))
    end
    return {0, math.ceil(retry_ms / 1000)}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms)
return {1, 0}
"""


async def enforce_rate_limit(
    *,
    scope: str,
    identifier: str,
    limit: int,
    window_seconds: int = 60,
) -> None:
    settings = get_settings()
    if not settings.rate_limit_enabled:
        return

    key = rate_limit_key(scope, identifier)
    now_ms = int(time.time() * 1000)
    window_ms = window_seconds * 1000
    member = f"{now_ms}:{uuid.uuid4().hex[:8]}"

    try:
        redis = get_redis()
        result = await redis.eval(
            _SLIDING_WINDOW_LUA,
            1,
            key,
            now_ms,
            window_ms,
            limit,
            member,
        )
        allowed, retry_after = int(result[0]), int(result[1])
    except RedisError as exc:
        # Decision 4.3: fail-open so transient Upstash hiccups never take down orders
        logger.warning("Rate limiter Redis error (fail-open): %s", exc)
        return

    if not allowed:
        raise RateLimitExceededError(retry_after=max(1, retry_after))


def rate_limit_user(scope: str, limit_setting: str) -> Callable[..., None]:
    """FastAPI dependency scoping limits strictly by authenticated user_id."""

    async def _dependency(
        current_user: CurrentUser = Depends(get_current_user),
    ) -> None:
        settings = get_settings()
        limit = int(getattr(settings, limit_setting))
        await enforce_rate_limit(
            scope=scope,
            identifier=str(current_user.id),
            limit=limit,
        )

    return _dependency