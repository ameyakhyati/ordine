import json
import time
import uuid
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.exceptions import ConflictError, NotFoundError
from app.models.dispatch_offer import DispatchOffer, OfferStatus
from app.models.order import OrderStatus
from app.models.user import RiderProfile
from app.queues.topics import publish_dispatch_order
from app.redis_client import (
    RIDERS_GEO_KEY,
    RIDERS_INACTIVE_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    rider_active_orders_key,
)
from app.schemas.rider import (
    RiderLocationResponse,
    RiderLocationUpdate,
    RiderShiftResponse,
    RiderShiftUpdate,
)
from app.services.routing import estimate_order_eta_minutes
from app.services.tracking import publish_order_event


async def record_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationUpdate,
) -> RiderLocationResponse:
    """Zero-Postgres-query 5-second GPS ingestion + live SSE fan-out via Redis."""
    redis = get_redis()
    rid = str(rider_id)

    # Decision 6.2: reject pings from explicitly off-shift riders
    if await redis.sismember(RIDERS_INACTIVE_KEY, rid):
        raise ConflictError(
            code="RIDER_OFF_SHIFT",
            message="Rider is currently off shift. Start shift before sending location updates.",
        )

    now_ts = time.time()
    recorded_at = datetime.fromtimestamp(now_ts, tz=UTC)

    # Single Redis pipeline: GEOADD (lng, lat, member) + ZADD last_seen + HGETALL active orders
    async with redis.pipeline(transaction=False) as pipe:
        pipe.geoadd(RIDERS_GEO_KEY, (payload.lng, payload.lat, rid))
        pipe.zadd(RIDERS_LAST_SEEN_KEY, {rid: now_ts})
        pipe.hgetall(rider_active_orders_key(rid))
        _, _, active_orders_raw = await pipe.execute()

    notified = 0
    for order_id_str, blob in (active_orders_raw or {}).items():
        try:
            meta = json.loads(blob)
            status = OrderStatus(meta["status"])
        except (ValueError, KeyError, json.JSONDecodeError):
            continue

        eta = estimate_order_eta_minutes(
            status=status,
            pickup_lat=float(meta["pickup_lat"]),
            pickup_lng=float(meta["pickup_lng"]),
            dropoff_lat=float(meta["dropoff_lat"]),
            dropoff_lng=float(meta["dropoff_lng"]),
            rider_lat=payload.lat,
            rider_lng=payload.lng,
        )
        await publish_order_event(
            order_id_str,
            "rider_location",
            {
                "status": status.value,
                "rider_id": rid,
                "rider_location": {"lat": payload.lat, "lng": payload.lng},
                "eta_minutes": eta,
            },
        )
        notified += 1

    return RiderLocationResponse(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        recorded_at=recorded_at,
        active_orders_notified=notified,
    )


async def find_nearby_online_riders(
    *,
    lat: float,
    lng: float,
    radius_km: float,
    count: int = 100,
) -> list[tuple[uuid.UUID, float]]:
    """Query Redis GEO sorted nearest-first, lazily filtering & pruning >60s silent riders."""
    settings = get_settings()
    redis = get_redis()

    raw_matches = await redis.geosearch(
        RIDERS_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=count,
        withdist=True,
    )
    if not raw_matches:
        return []

    candidate_ids = [str(member) for member, _ in raw_matches]
    async with redis.pipeline(transaction=False) as pipe:
        for cid in candidate_ids:
            pipe.zscore(RIDERS_LAST_SEEN_KEY, cid)
        pipe.smismember(RIDERS_INACTIVE_KEY, candidate_ids)
        results = await pipe.execute()

    last_seen_scores = results[:-1]
    inactive_flags = results[-1]

    cutoff = time.time() - settings.rider_offline_seconds
    online: list[tuple[uuid.UUID, float]] = []
    stale_ids: list[str] = []

    for (member, dist_km), last_seen, is_inactive in zip(
        raw_matches, last_seen_scores, inactive_flags, strict=True
    ):
        mid = str(member)
        if is_inactive or last_seen is None or float(last_seen) < cutoff:
            stale_ids.append(mid)
            continue
        try:
            online.append((uuid.UUID(mid), float(dist_km)))
        except ValueError:
            stale_ids.append(mid)

    # Opportunistic cleanup of expired/inactive riders (zero idle Redis polling)
    if stale_ids:
        async with redis.pipeline(transaction=False) as pipe:
            pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
            pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_ids)
            await pipe.execute()

    return online


async def set_rider_shift(
    db: AsyncSession,
    *,
    rider_id: uuid.UUID,
    payload: RiderShiftUpdate,
) -> RiderShiftResponse:
    now = datetime.now(UTC)
    rider = (
        await db.execute(
            select(RiderProfile)
            .where(RiderProfile.user_id == rider_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if rider is None:
        raise NotFoundError("Rider", rider_id)

    declined_order_ids: list[uuid.UUID] = []

    if not payload.is_active:
        if rider.active_order_count > 0:
            raise ConflictError(
                code="RIDER_HAS_ACTIVE_ORDERS",
                message="Cannot end shift while carrying active orders.",
                details={"active_order_count": rider.active_order_count},
            )
        # Auto-decline any currently ringing PENDING offers
        declined_rows = await db.execute(
            update(DispatchOffer)
            .where(
                DispatchOffer.rider_id == rider_id,
                DispatchOffer.status == OfferStatus.PENDING,
            )
            .values(status=OfferStatus.DECLINED, responded_at=now)
            .returning(DispatchOffer.order_id)
        )
        declined_order_ids = list(declined_rows.scalars().all())
        rider.is_active = False
    else:
        rider.is_active = True

    await db.commit()

    # Post-commit Redis presence updates & immediate re-dispatch of declined orders
    redis = get_redis()
    rid = str(rider_id)
    async with redis.pipeline(transaction=False) as pipe:
        if not payload.is_active:
            pipe.sadd(RIDERS_INACTIVE_KEY, rid)
            pipe.zrem(RIDERS_GEO_KEY, rid)
            pipe.zrem(RIDERS_LAST_SEEN_KEY, rid)
        else:
            pipe.srem(RIDERS_INACTIVE_KEY, rid)
            if payload.lat is not None and payload.lng is not None:
                pipe.geoadd(RIDERS_GEO_KEY, (payload.lng, payload.lat, rid))
                pipe.zadd(RIDERS_LAST_SEEN_KEY, {rid: time.time()})
        await pipe.execute()

    for order_id in declined_order_ids:
        await publish_dispatch_order(
            order_id,
            attempt=0,
            idempotency_suffix=f"declined-{int(time.time())}",
        )

    return RiderShiftResponse(
        rider_id=rider_id,
        is_active=rider.is_active,
        active_order_count=rider.active_order_count,
        declined_offer_count=len(declined_order_ids),
    )