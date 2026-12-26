from redis.asyncio import Redis

from app.config import get_settings

# Canonical Redis keys
RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"
RIDERS_INACTIVE_KEY = "riders:inactive"


def order_events_channel(order_id: str) -> str:
    return f"order:{order_id}:events"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:{rider_id}:active_orders"


def rate_limit_key(scope: str, user_id: str) -> str:
    return f"rl:{scope}:{user_id}"


_redis_client: Redis | None = None


def get_redis() -> Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = Redis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            health_check_interval=30,
        )
    return _redis_client


async def close_redis() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None