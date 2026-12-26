import asyncio
import contextlib
import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from redis.exceptions import RedisError

from app.config import get_settings
from app.models.order import Order, OrderStatus
from app.redis_client import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    order_events_channel,
    rider_active_orders_key,
)
from app.services.routing import estimate_order_eta_minutes

logger = logging.getLogger(__name__)


async def sync_rider_active_order(order: Order) -> None:
    """Keep Redis cache `rider:{id}:active_orders` synced after DB commit."""
    if order.rider_id is None:
        return

    key = rider_active_orders_key(str(order.rider_id))
    redis = get_redis()

    try:
        if order.status in (OrderStatus.READY, OrderStatus.PICKED_UP):
            payload = json.dumps(
                {
                    "order_id": str(order.id),
                    "status": order.status.value,
                    "pickup_lat": order.pickup_lat,
                    "pickup_lng": order.pickup_lng,
                    "dropoff_lat": order.dropoff_lat,
                    "dropoff_lng": order.dropoff_lng,
                }
            )
            await redis.hset(key, str(order.id), payload)
        else:
            await redis.hdel(key, str(order.id))
    except RedisError as exc:
        logger.warning("Failed syncing active order cache for rider %s: %s", order.rider_id, exc)


async def remove_rider_active_order(rider_id: uuid.UUID, order_id: uuid.UUID) -> None:
    try:
        redis = get_redis()
        await redis.hdel(rider_active_orders_key(str(rider_id)), str(order_id))
    except RedisError as exc:
        logger.warning("Failed removing active order cache for rider %s: %s", rider_id, exc)


async def get_rider_coordinates(
    rider_id: uuid.UUID,
    *,
    require_fresh: bool = True,
) -> tuple[float, float] | None:
    """Return (lat, lng) for a rider from Redis GEO, or None if absent or stale (>60s)."""
    settings = get_settings()
    try:
        redis = get_redis()
        if require_fresh:
            last_seen = await redis.zscore(RIDERS_LAST_SEEN_KEY, str(rider_id))
            if last_seen is None or (time.time() - float(last_seen)) > settings.rider_offline_seconds:
                return None

        positions = await redis.geopos(RIDERS_GEO_KEY, str(rider_id))
        if positions and positions[0] is not None:
            lng, lat = positions[0]
            return float(lat), float(lng)
    except RedisError as exc:
        logger.warning("Failed reading GEOPOS/last_seen for rider %s: %s", rider_id, exc)
    return None


async def publish_order_event(
    order_id: uuid.UUID | str,
    event_type: str,
    data: dict[str, Any],
) -> None:
    envelope = {
        "event": event_type,
        "order_id": str(order_id),
        "timestamp": datetime.now(UTC).isoformat(),
        **data,
    }
    try:
        redis = get_redis()
        await redis.publish(order_events_channel(str(order_id)), json.dumps(envelope))
    except RedisError as exc:
        logger.warning("Failed publishing SSE event for order %s: %s", order_id, exc)


async def build_order_snapshot(order: Order) -> dict[str, Any]:
    rider_lat: float | None = None
    rider_lng: float | None = None
    if order.rider_id is not None:
        coords = await get_rider_coordinates(order.rider_id)
        if coords is not None:
            rider_lat, rider_lng = coords

    eta_minutes = estimate_order_eta_minutes(
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
    )

    return {
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "batch_id": str(order.batch_id) if order.batch_id else None,
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "eta_minutes": eta_minutes,
        "timestamp": datetime.now(UTC).isoformat(),
    }


async def publish_order_status_event(order: Order) -> None:
    snapshot = await build_order_snapshot(order)
    await publish_order_event(order.id, "status_update", snapshot)


def _format_sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def stream_order_tracking(
    order_id: uuid.UUID,
    initial_snapshot: dict[str, Any] | None = None,
    snapshot_loader: Callable[[], Awaitable[dict[str, Any]]] | None = None,
) -> AsyncGenerator[str, None]:
    """Subscribe first so no events are missed, yield initial snapshot, then stream live events."""
    settings = get_settings()
    channel = order_events_channel(str(order_id))

    redis = get_redis()
    pubsub = redis.pubsub()
    started_at = time.monotonic()
    last_emit = started_at

    try:
        # Subscribe BEFORE reading/yielding snapshot so concurrent updates aren't lost
        await pubsub.subscribe(channel)
        snapshot = (
            await snapshot_loader()
            if snapshot_loader is not None
            else (initial_snapshot or {})
        )
        yield _format_sse("snapshot", snapshot)
        last_emit = time.monotonic()

        if snapshot.get("status") in (
            OrderStatus.DELIVERED.value,
            OrderStatus.CANCELLED.value,
        ):
            return

        while True:
            elapsed = time.monotonic() - started_at
            if elapsed >= settings.sse_max_duration_seconds:
                yield _format_sse(
                    "reconnect",
                    {
                        "order_id": str(order_id),
                        "reason": "stream_max_duration_reached",
                    },
                )
                return

            message = await pubsub.get_message(
                ignore_subscribe_messages=True,
                timeout=1.0,
            )
            if message is not None and message.get("type") == "message":
                raw_data = message.get("data")
                try:
                    parsed = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
                except (TypeError, json.JSONDecodeError):
                    parsed = {"raw": str(raw_data)}

                event_name = parsed.get("event", "update") if isinstance(parsed, dict) else "update"
                yield _format_sse(
                    event_name,
                    parsed if isinstance(parsed, dict) else {"data": parsed},
                )
                last_emit = time.monotonic()

                if isinstance(parsed, dict) and parsed.get("status") in (
                    OrderStatus.DELIVERED.value,
                    OrderStatus.CANCELLED.value,
                ):
                    return
            elif time.monotonic() - last_emit >= settings.sse_keepalive_seconds:
                yield ": keepalive\n\n"
                last_emit = time.monotonic()

            await asyncio.sleep(0.05)
    except asyncio.CancelledError:
        raise
    except RedisError as exc:
        logger.warning("SSE Pub/Sub error for order %s: %s", order_id, exc)
        yield _format_sse(
            "reconnect",
            {"order_id": str(order_id), "reason": "pubsub_disconnected"},
        )
    finally:
        with contextlib.suppress(Exception):
            await pubsub.unsubscribe(channel)
        with contextlib.suppress(Exception):
            await pubsub.aclose()