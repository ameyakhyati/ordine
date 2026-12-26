import logging
import math
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import exists, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.exceptions import ConflictError, ForbiddenError, NotFoundError
from app.models.dispatch_offer import DispatchOffer, OfferStatus
from app.models.order import Order, OrderStatus
from app.models.user import RiderProfile
from app.queues.topics import publish_dispatch_order, publish_expire_offer
from app.schemas.rider import AcceptOfferResponse, RiderOfferItem, RiderOffersResponse
from app.services.locations import find_nearby_online_riders
from app.services.routing import compute_batch_added_detour_km
from app.services.tracking import publish_order_status_event, sync_rider_active_order

logger = logging.getLogger(__name__)


async def _expire_overdue_offers(db: AsyncSession, now: datetime) -> list[uuid.UUID]:
    """Lazily mark overdue PENDING offers EXPIRED so delayed queue jobs never stall dispatch."""
    result = await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at <= now,
        )
        .values(status=OfferStatus.EXPIRED, responded_at=now)
        .returning(DispatchOffer.order_id)
    )
    return list(result.scalars().all())


async def _find_batch_candidates(
    db: AsyncSession,
    *,
    order: Order,
    online_rider_ids: set[uuid.UUID],
) -> list[uuid.UUID]:
    """Return online riders eligible for same-restaurant 2-order route batching, best detour first."""
    if not online_rider_ids:
        return []

    settings = get_settings()
    stmt = (
        select(Order, RiderProfile)
        .join(RiderProfile, RiderProfile.user_id == Order.rider_id)
        .where(
            Order.restaurant_id == order.restaurant_id,
            Order.status == OrderStatus.READY,
            Order.batch_id.is_(None),
            Order.id != order.id,
            Order.rider_id.in_(online_rider_ids),
            RiderProfile.is_active.is_(True),
            RiderProfile.active_order_count < RiderProfile.capacity,
        )
    )
    rows = (await db.execute(stmt)).all()

    ranked: list[tuple[float, uuid.UUID]] = []
    seen_riders: set[uuid.UUID] = set()
    for sibling_order, rider_profile in rows:
        if rider_profile.user_id in seen_riders:
            continue
        detour = compute_batch_added_detour_km(
            pickup_lat=order.pickup_lat,
            pickup_lng=order.pickup_lng,
            drop_a_lat=sibling_order.dropoff_lat,
            drop_a_lng=sibling_order.dropoff_lng,
            drop_b_lat=order.dropoff_lat,
            drop_b_lng=order.dropoff_lng,
        )
        if detour <= settings.batch_max_detour_km:
            ranked.append((detour, rider_profile.user_id))
            seen_riders.add(rider_profile.user_id)

    ranked.sort(key=lambda item: item[0])
    return [rider_id for _, rider_id in ranked]


async def _build_candidates_for_radius(
    db: AsyncSession,
    *,
    order: Order,
    radius_km: float,
    now: datetime,
    previously_offered: set[uuid.UUID],
    expired_only_riders: set[uuid.UUID],
    last_offered_at: dict[uuid.UUID, datetime],
) -> list[uuid.UUID]:
    """Query Redis GEO at `radius_km`, filter eligible free riders in SQL, and rank candidates."""
    nearby = await find_nearby_online_riders(
        lat=order.pickup_lat,
        lng=order.pickup_lng,
        radius_km=radius_km,
    )
    ordered_nearby_ids = [rid for rid, _ in nearby]
    if not ordered_nearby_ids:
        return []

    has_live_pending_offer = exists(
        select(DispatchOffer.id).where(
            DispatchOffer.rider_id == RiderProfile.user_id,
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at > now,
        )
    )
    eligible_rows = await db.execute(
        select(RiderProfile.user_id).where(
            RiderProfile.user_id.in_(ordered_nearby_ids),
            RiderProfile.is_active.is_(True),
            RiderProfile.active_order_count < RiderProfile.capacity,
            ~has_live_pending_offer,
        )
    )
    eligible_set = set(eligible_rows.scalars().all())
    if not eligible_set:
        return []

    batch_candidates = await _find_batch_candidates(
        db,
        order=order,
        online_rider_ids=eligible_set,
    )
    batch_set = set(batch_candidates)

    sweep1_candidates = [
        rid for rid in batch_candidates if rid not in previously_offered
    ] + [
        rid
        for rid in ordered_nearby_ids
        if rid in eligible_set
        and rid not in batch_set
        and rid not in previously_offered
    ]

    distance_rank = {rid: idx for idx, rid in enumerate(ordered_nearby_ids)}
    sweep2_candidates = sorted(
        [rid for rid in ordered_nearby_ids if rid in eligible_set and rid in expired_only_riders],
        key=lambda rid: (last_offered_at.get(rid, datetime.min.replace(tzinfo=UTC)), distance_rank[rid]),
    )
    return sweep1_candidates + sweep2_candidates


async def dispatch_order(
    db: AsyncSession,
    *,
    order_id: uuid.UUID,
    attempt: int = 0,
) -> DispatchOffer | None:
    """Find the best available online rider and create an exclusive 30s PENDING offer."""
    settings = get_settings()
    now = datetime.now(UTC)

    # Lazily expire overdue offers before evaluating rider availability
    lazily_expired_orders = await _expire_overdue_offers(db, now)
    if lazily_expired_orders:
        await db.commit()
        for expired_oid in set(lazily_expired_orders):
            if expired_oid != order_id:
                try:
                    await publish_dispatch_order(
                        expired_oid,
                        attempt=0,
                        idempotency_suffix=f"lazy-expired-{int(time.time())}",
                    )
                except Exception:
                    logger.exception("Failed to re-dispatch lazily expired order_id=%s", expired_oid)

    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None or order.status != OrderStatus.READY or order.rider_id is not None:
        return None

    # Fast pre-check before Redis GEO I/O
    existing_pending = (
        await db.execute(
            select(DispatchOffer).where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING,
                DispatchOffer.expires_at > now,
            )
        )
    ).scalar_one_or_none()
    if existing_pending is not None:
        return existing_pending

    # Gather prior offer history (including latest created_at per rider for round-robin sweep 2)
    history_rows = (
        await db.execute(
            select(
                DispatchOffer.rider_id,
                DispatchOffer.status,
                DispatchOffer.created_at,
            ).where(DispatchOffer.order_id == order.id)
        )
    ).all()
    declined_riders = {rid for rid, st, _ in history_rows if st == OfferStatus.DECLINED}
    previously_offered = {rid for rid, _, _ in history_rows}
    expired_only_riders = {
        rid for rid, st, _ in history_rows if st == OfferStatus.EXPIRED
    } - declined_riders
    last_offered_at: dict[uuid.UUID, datetime] = {}
    for rid, _, created_at in history_rows:
        if rid not in last_offered_at or created_at > last_offered_at[rid]:
            last_offered_at[rid] = created_at

    # Search 5 km first; widen to 10 km whenever 0 eligible free riders remain in 5 km
    candidates = await _build_candidates_for_radius(
        db,
        order=order,
        radius_km=settings.dispatch_initial_radius_km,
        now=now,
        previously_offered=previously_offered,
        expired_only_riders=expired_only_riders,
        last_offered_at=last_offered_at,
    )
    if not candidates and settings.dispatch_max_radius_km > settings.dispatch_initial_radius_km:
        candidates = await _build_candidates_for_radius(
            db,
            order=order,
            radius_km=settings.dispatch_max_radius_km,
            now=now,
            previously_offered=previously_offered,
            expired_only_riders=expired_only_riders,
            last_offered_at=last_offered_at,
        )

    if candidates:
        # Lock the order row before creating an offer so a concurrent cancel/assign can't race
        locked_order = (
            await db.execute(select(Order).where(Order.id == order_id).with_for_update())
        ).scalar_one_or_none()
        if (
            locked_order is None
            or locked_order.status != OrderStatus.READY
            or locked_order.rider_id is not None
        ):
            await db.rollback()
            return None

        live_offer = (
            await db.execute(
                select(DispatchOffer).where(
                    DispatchOffer.order_id == locked_order.id,
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > now,
                )
            )
        ).scalar_one_or_none()
        if live_offer is not None:
            await db.rollback()
            return live_offer

        created_offer: DispatchOffer | None = None
        for candidate_rider_id in candidates:
            offer = DispatchOffer(
                order_id=locked_order.id,
                rider_id=candidate_rider_id,
                status=OfferStatus.PENDING,
                expires_at=now + timedelta(seconds=settings.offer_timeout_seconds),
            )
            try:
                async with db.begin_nested():
                    db.add(offer)
                    await db.flush()
                created_offer = offer
                break
            except IntegrityError as exc:
                err_msg = str(exc.orig).lower() if exc.orig else str(exc).lower()
                if (
                    "uq_dispatch_offers_pending_order" in err_msg
                    or "uq_dispatch_offers_accepted_order" in err_msg
                ):
                    await db.rollback()
                    return None
                # Concurrent worker just offered this rider: try next candidate
                continue

        if created_offer is not None:
            await db.commit()
            await db.refresh(created_offer)
            try:
                await publish_expire_offer(
                    created_offer.id,
                    delay_seconds=settings.offer_timeout_seconds,
                )
            except Exception:
                logger.exception(
                    "Failed to enqueue expire_offer for offer_id=%s", created_offer.id
                )
            return created_offer
        await db.rollback()

    # No candidate available right now: re-enqueue briefly during burst spikes
    if attempt < settings.dispatch_max_spike_retries:
        try:
            await publish_dispatch_order(
                order_id,
                attempt=attempt + 1,
                delay_seconds=settings.dispatch_spike_retry_delay_seconds,
                idempotency_suffix=f"spike-{int(time.time())}",
            )
        except Exception:
            logger.exception("Failed to enqueue spike retry for order_id=%s", order_id)
        return None

    # Exhausted burst retries: record ops delay classification (sweeper & rider completions still wake it)
    await db.execute(
        update(Order)
        .where(Order.id == order_id, Order.rider_id.is_(None))
        .values(delay_reason="no_riders_available")
    )
    await db.commit()
    logger.warning("Order %s exhausted dispatch retries (no_riders_available).", order_id)
    return None


async def sweep_stranded_orders(db: AsyncSession, *, limit: int = 100) -> dict[str, int]:
    """Expire overdue offers and re-enqueue unassigned READY orders that have no active offer."""
    now = datetime.now(UTC)
    expired_order_ids = await _expire_overdue_offers(db, now)
    if expired_order_ids:
        await db.commit()

    has_live_offer = exists(
        select(DispatchOffer.id).where(
            DispatchOffer.order_id == Order.id,
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at > now,
        )
    )
    waiting_ids = (
        await db.execute(
            select(Order.id)
            .where(
                Order.status == OrderStatus.READY,
                Order.rider_id.is_(None),
                ~has_live_offer,
            )
            .order_by(Order.ready_at.asc().nulls_last(), Order.created_at.asc())
            .limit(limit)
        )
    ).scalars().all()

    ts = int(time.time())
    requeued = 0
    for oid in waiting_ids:
        try:
            await publish_dispatch_order(
                oid,
                attempt=0,
                idempotency_suffix=f"sweep-{ts}",
            )
            requeued += 1
        except Exception:
            logger.exception("Sweeper failed to re-enqueue order_id=%s", oid)

    return {
        "expired_offers": len(expired_order_ids),
        "requeued_orders": requeued,
    }


async def expire_offer(db: AsyncSession, *, offer_id: uuid.UUID) -> bool:
    """Expire an unanswered PENDING offer after 30s and cascade to the next nearest rider."""
    now = datetime.now(UTC)

    offer = (
        await db.execute(
            select(DispatchOffer)
            .where(DispatchOffer.id == offer_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if offer is None or offer.status != OfferStatus.PENDING:
        await db.rollback()
        return False

    if offer.expires_at > now:
        # Queue delivered early: re-enqueue for the remaining seconds instead of dropping
        remaining_seconds = max(1, math.ceil((offer.expires_at - now).total_seconds()))
        await db.rollback()
        try:
            await publish_expire_offer(offer_id, delay_seconds=remaining_seconds)
        except Exception:
            logger.exception("Failed to re-enqueue early expire_offer for offer_id=%s", offer_id)
        return False

    offer.status = OfferStatus.EXPIRED
    offer.responded_at = now
    order_id = offer.order_id
    await db.commit()

    # Cascade to next nearest rider AFTER commit
    await publish_dispatch_order(
        order_id,
        attempt=0,
        idempotency_suffix=f"expired-{offer_id}",
    )
    return True


async def list_rider_offers(
    db: AsyncSession, *, rider_id: uuid.UUID
) -> RiderOffersResponse:
    now = datetime.now(UTC)
    rows = (
        await db.execute(
            select(DispatchOffer)
            .where(
                DispatchOffer.rider_id == rider_id,
                DispatchOffer.status == OfferStatus.PENDING,
                DispatchOffer.expires_at > now,
            )
            .order_by(DispatchOffer.created_at.asc())
        )
    ).scalars().all()
    return RiderOffersResponse(
        offers=[
            RiderOfferItem(offer_id=offer.id, order_id=offer.order_id)
            for offer in rows
        ]
    )


async def accept_offer(
    db: AsyncSession,
    *,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> AcceptOfferResponse:
    """Atomically accept an offer using fixed-order row locking to guarantee zero double assignment."""
    settings = get_settings()
    now = datetime.now(UTC)

    # Lightweight pre-lookup to discover order_id & potential batch sibling before locking
    offer_meta = (
        await db.execute(
            select(DispatchOffer.order_id, DispatchOffer.rider_id).where(
                DispatchOffer.id == offer_id
            )
        )
    ).one_or_none()
    if offer_meta is None:
        raise NotFoundError("Offer", offer_id)

    target_order_id, offer_rider_id = offer_meta
    if offer_rider_id != rider_id:
        raise ForbiddenError("This offer does not belong to the specified rider.")

    target_restaurant_id = (
        await db.execute(
            select(Order.restaurant_id).where(Order.id == target_order_id)
        )
    ).scalar_one_or_none()
    if target_restaurant_id is None:
        raise NotFoundError("Order", target_order_id)

    sibling_order_id = (
        await db.execute(
            select(Order.id)
            .where(
                Order.rider_id == rider_id,
                Order.restaurant_id == target_restaurant_id,
                Order.status == OrderStatus.READY,
                Order.batch_id.is_(None),
                Order.id != target_order_id,
            )
            .limit(1)
        )
    ).scalar_one_or_none()

    # LOCK ORDER STEP 1: Lock Order row(s) in deterministic sorted UUID order
    order_ids_to_lock = sorted(
        {target_order_id} | ({sibling_order_id} if sibling_order_id else set())
    )
    locked_orders_list = (
        await db.execute(
            select(Order)
            .where(Order.id.in_(order_ids_to_lock))
            .order_by(Order.id.asc())
            .with_for_update()
        )
    ).scalars().all()
    locked_orders = {o.id: o for o in locked_orders_list}
    order = locked_orders.get(target_order_id)
    if order is None:
        raise NotFoundError("Order", target_order_id)

    # LOCK ORDER STEP 2: Lock RiderProfile row
    rider = (
        await db.execute(
            select(RiderProfile)
            .where(RiderProfile.user_id == rider_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if rider is None:
        raise NotFoundError("Rider", rider_id)

    # LOCK ORDER STEP 3: Lock DispatchOffer row
    offer = (
        await db.execute(
            select(DispatchOffer)
            .where(DispatchOffer.id == offer_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if offer is None:
        raise NotFoundError("Offer", offer_id)

    # Verify all invariants under lock (capture ORM attributes before any rollback/commit)
    if offer.status != OfferStatus.PENDING:
        offer_status = offer.status.value
        await db.rollback()
        raise ConflictError(
            code="OFFER_NOT_PENDING",
            message=f"Offer is no longer pending (current status: '{offer_status}').",
            details={"offer_status": offer_status},
        )

    if offer.expires_at <= now:
        # Late accept at second 30.1+: expire immediately & re-dispatch to next rider
        expires_at_iso = offer.expires_at.isoformat()
        offer.status = OfferStatus.EXPIRED
        offer.responded_at = now
        await db.commit()
        await publish_dispatch_order(
            target_order_id,
            attempt=0,
            idempotency_suffix=f"late-accept-{offer_id}",
        )
        raise ConflictError(
            code="OFFER_EXPIRED",
            message="Offer acceptance window (30s) has expired.",
            details={"expires_at": expires_at_iso},
        )

    if order.status != OrderStatus.READY or order.rider_id is not None:
        order_status = order.status.value
        offer.status = OfferStatus.CANCELLED
        offer.responded_at = now
        await db.commit()
        raise ConflictError(
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for assignment.",
            details={"order_status": order_status},
        )

    if not rider.is_active:
        await db.rollback()
        raise ConflictError(
            code="RIDER_OFF_SHIFT",
            message="Rider is off shift and cannot accept offers.",
        )

    if rider.active_order_count >= rider.capacity:
        active_count = rider.active_order_count
        capacity = rider.capacity
        await db.rollback()
        raise ConflictError(
            code="RIDER_AT_CAPACITY",
            message="Rider has reached maximum concurrent order capacity.",
            details={
                "active_order_count": active_count,
                "capacity": capacity,
            },
        )

    # Atomic assignment
    order.rider_id = rider.user_id
    order.assigned_at = now
    if order.delay_reason == "no_riders_available":
        order.delay_reason = None
    offer.status = OfferStatus.ACCEPTED
    offer.responded_at = now
    rider.active_order_count += 1

    # Bonus #2: Stamp shared batch_id if paired with an eligible same-restaurant READY order
    batched_sibling: Order | None = None
    if sibling_order_id is not None:
        candidate_sibling = locked_orders.get(sibling_order_id)
        if (
            candidate_sibling is not None
            and candidate_sibling.rider_id == rider.user_id
            and candidate_sibling.restaurant_id == order.restaurant_id
            and candidate_sibling.status == OrderStatus.READY
            and candidate_sibling.batch_id is None
        ):
            detour_km = compute_batch_added_detour_km(
                pickup_lat=order.pickup_lat,
                pickup_lng=order.pickup_lng,
                drop_a_lat=candidate_sibling.dropoff_lat,
                drop_a_lng=candidate_sibling.dropoff_lng,
                drop_b_lat=order.dropoff_lat,
                drop_b_lng=order.dropoff_lng,
            )
            if detour_km <= settings.batch_max_detour_km:
                batch_uuid = uuid.uuid4()
                order.batch_id = batch_uuid
                candidate_sibling.batch_id = batch_uuid
                batched_sibling = candidate_sibling

    assigned_batch_id = order.batch_id
    new_active_count = rider.active_order_count
    await db.commit()

    # Post-commit Redis cache sync & live SSE notifications
    await sync_rider_active_order(order)
    await publish_order_status_event(order)
    if batched_sibling is not None:
        await sync_rider_active_order(batched_sibling)
        await publish_order_status_event(batched_sibling)

    return AcceptOfferResponse(
        offer_id=offer_id,
        order_id=target_order_id,
        rider_id=rider_id,
        batch_id=assigned_batch_id,
        active_order_count=new_active_count,
    )