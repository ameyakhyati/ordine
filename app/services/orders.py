import hashlib
import json
import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import delete, exists, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser
from app.config import get_settings
from app.exceptions import (
    ConflictError,
    ForbiddenError,
    NotFoundError,
    ValidationDomainError,
)
from app.models.dispatch_offer import DispatchOffer, OfferStatus
from app.models.idempotency_key import IdempotencyKey
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.user import RestaurantProfile, RiderProfile, UserRole
from app.queues.topics import publish_dispatch_order
from app.schemas.order import OrderCreate, OrderResponse, OrderStatusUpdate
from app.services.routing import estimate_order_eta_minutes
from app.services.tracking import (
    get_rider_coordinates,
    publish_order_status_event,
    remove_rider_active_order,
    sync_rider_active_order,
)

logger = logging.getLogger(__name__)

# Legal forward transitions (CANCELLED handled separately with role cutoffs)
_LEGAL_FORWARD_TRANSITIONS: dict[OrderStatus, OrderStatus] = {
    OrderStatus.PLACED: OrderStatus.ACCEPTED,
    OrderStatus.ACCEPTED: OrderStatus.READY,
    OrderStatus.READY: OrderStatus.PICKED_UP,
    OrderStatus.PICKED_UP: OrderStatus.DELIVERED,
}

# Standard food-delivery cancellation cutoffs (Phase C Decision 2)
_CANCEL_ALLOWED_BY_ROLE: dict[UserRole, frozenset[OrderStatus]] = {
    UserRole.CUSTOMER: frozenset({OrderStatus.PLACED}),
    UserRole.RESTAURANT: frozenset(
        {OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY}
    ),
    UserRole.ADMIN: frozenset(
        {
            OrderStatus.PLACED,
            OrderStatus.ACCEPTED,
            OrderStatus.READY,
            OrderStatus.PICKED_UP,
        }
    ),
    UserRole.RIDER: frozenset(),
}


def _compute_order_request_hash(user_id: uuid.UUID, payload: OrderCreate) -> str:
    canonical = {
        "user_id": str(user_id),
        "restaurant_id": str(payload.restaurant_id),
        "total": str(payload.total),
        "dropoff_lat": payload.dropoff_lat,
        "dropoff_lng": payload.dropoff_lng,
        "items": [item.model_dump(mode="json") for item in payload.items],
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()


async def _serialize_order_with_eta(order: Order) -> dict[str, Any]:
    rider_lat: float | None = None
    rider_lng: float | None = None
    if order.rider_id is not None:
        coords = await get_rider_coordinates(order.rider_id)
        if coords is not None:
            rider_lat, rider_lng = coords

    eta = estimate_order_eta_minutes(
        status=order.status,
        pickup_lat=order.pickup_lat,
        pickup_lng=order.pickup_lng,
        dropoff_lat=order.dropoff_lat,
        dropoff_lng=order.dropoff_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
    )
    resp = OrderResponse.model_validate(order)
    resp.eta_minutes = eta
    return resp.model_dump(mode="json")


def _assert_transition_authorized(
    order: Order,
    current_user: CurrentUser,
    target: OrderStatus,
) -> None:
    """Verify ownership and role permissions BEFORE checking state transitions (no 409 status leak)."""
    if current_user.role == UserRole.ADMIN:
        return

    if current_user.role == UserRole.CUSTOMER:
        if order.customer_id != current_user.id:
            raise ForbiddenError("You do not have permission to update this order.")
        if target != OrderStatus.CANCELLED:
            raise ForbiddenError("Customers may only cancel orders.")
        return

    if current_user.role == UserRole.RESTAURANT:
        if order.restaurant_id != current_user.id:
            raise ForbiddenError("Only the owning restaurant can update this order.")
        if target not in (OrderStatus.ACCEPTED, OrderStatus.READY, OrderStatus.CANCELLED):
            raise ForbiddenError(
                "Restaurants may only mark orders ACCEPTED, READY, or CANCELLED."
            )
        return

    if current_user.role == UserRole.RIDER:
        if target == OrderStatus.CANCELLED:
            raise ForbiddenError("Riders cannot cancel orders directly.")
        if target not in (OrderStatus.PICKED_UP, OrderStatus.DELIVERED):
            raise ForbiddenError(
                "Riders may only mark assigned orders PICKED_UP or DELIVERED."
            )
        if order.rider_id != current_user.id:
            raise ForbiddenError("Only the assigned rider can update this order.")
        return

    raise ForbiddenError("You do not have permission to update this order.")


async def _wake_waiting_ready_orders(db: AsyncSession, *, limit: int = 2) -> None:
    """Re-enqueue oldest unassigned READY orders with no active offer when a rider frees capacity."""
    now = datetime.now(UTC)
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
    for waiting_id in waiting_ids:
        try:
            await publish_dispatch_order(
                waiting_id,
                attempt=0,
                idempotency_suffix=f"rider-freed-{ts}",
            )
        except Exception:
            logger.exception("Failed to wake waiting READY order_id=%s", waiting_id)


async def create_order(
    db: AsyncSession,
    *,
    current_user: CurrentUser,
    payload: OrderCreate,
    idempotency_key: str | None = None,
) -> tuple[int, dict[str, Any]]:
    settings = get_settings()
    clean_key = idempotency_key.strip() if idempotency_key else None
    if clean_key and len(clean_key) > 255:
        raise ValidationDomainError(
            code="INVALID_IDEMPOTENCY_KEY",
            message="Idempotency-Key must be at most 255 characters.",
        )

    now = datetime.now(UTC)

    # Atomic single-transaction insert-first idempotency (Step 2B locked)
    if clean_key:
        req_hash = _compute_order_request_hash(current_user.id, payload)

        # Clean up an expired key for this (user, key) before attempting insert
        await db.execute(
            delete(IdempotencyKey).where(
                IdempotencyKey.user_id == current_user.id,
                IdempotencyKey.key == clean_key,
                IdempotencyKey.expires_at <= now,
            )
        )

        insert_idem = (
            pg_insert(IdempotencyKey)
            .values(
                user_id=current_user.id,
                key=clean_key,
                request_hash=req_hash,
                status_code=201,
                response_body={},
                expires_at=now + timedelta(hours=settings.idempotency_ttl_hours),
            )
            .on_conflict_do_nothing(
                index_elements=[IdempotencyKey.user_id, IdempotencyKey.key]
            )
            .returning(IdempotencyKey.key)
        )
        won_key = (await db.execute(insert_idem)).scalar_one_or_none()

        if won_key is None:
            # Postgres automatically blocked on the unique index until Winner committed
            existing = (
                await db.execute(
                    select(IdempotencyKey).where(
                        IdempotencyKey.user_id == current_user.id,
                        IdempotencyKey.key == clean_key,
                    )
                )
            ).scalar_one_or_none()
            if existing is None:
                await db.rollback()
                raise ConflictError(
                    code="IDEMPOTENCY_CONFLICT",
                    message="Concurrent request failed; please retry.",
                )
            existing_hash = existing.request_hash
            existing_status = existing.status_code
            existing_body = existing.response_body
            await db.rollback()
            if existing_hash != req_hash:
                raise ConflictError(
                    code="IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD",
                    message="Idempotency-Key was already used with a different request payload.",
                )
            return existing_status, existing_body

    # Derive pickup coordinates server-side from restaurant_profiles
    restaurant = (
        await db.execute(
            select(RestaurantProfile).where(
                RestaurantProfile.user_id == payload.restaurant_id
            )
        )
    ).scalar_one_or_none()
    if restaurant is None:
        await db.rollback()
        raise NotFoundError("Restaurant", payload.restaurant_id)

    assert payload.total is not None
    order = Order(
        customer_id=current_user.id,
        restaurant_id=restaurant.user_id,
        status=OrderStatus.PLACED,
        payment_status=PaymentStatus.PENDING,
        total=payload.total,
        items=[item.model_dump(mode="json") for item in payload.items],
        pickup_lat=restaurant.lat,
        pickup_lng=restaurant.lng,
        dropoff_lat=payload.dropoff_lat,
        dropoff_lng=payload.dropoff_lng,
    )
    db.add(order)
    await db.flush()
    await db.refresh(order)

    serialized = await _serialize_order_with_eta(order)

    if clean_key:
        await db.execute(
            update(IdempotencyKey)
            .where(
                IdempotencyKey.user_id == current_user.id,
                IdempotencyKey.key == clean_key,
            )
            .values(status_code=201, response_body=serialized)
        )

    await db.commit()
    return 201, serialized


async def get_order_for_user(
    db: AsyncSession,
    *,
    order_id: uuid.UUID,
    current_user: CurrentUser,
) -> Order:
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order", order_id)

    if current_user.role == UserRole.ADMIN:
        return order
    if current_user.role == UserRole.CUSTOMER and order.customer_id == current_user.id:
        return order
    if current_user.role == UserRole.RESTAURANT and order.restaurant_id == current_user.id:
        return order
    if current_user.role == UserRole.RIDER:
        if order.rider_id == current_user.id:
            return order
        # Decision 5.2: allow a rider holding an active PENDING offer to inspect the order
        pending_offer = (
            await db.execute(
                select(DispatchOffer.id).where(
                    DispatchOffer.order_id == order.id,
                    DispatchOffer.rider_id == current_user.id,
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > datetime.now(UTC),
                )
            )
        ).scalar_one_or_none()
        if pending_offer is not None:
            return order

    raise ForbiddenError("You do not have permission to view this order.")


async def get_order_response(
    db: AsyncSession,
    *,
    order_id: uuid.UUID,
    current_user: CurrentUser,
) -> dict[str, Any]:
    order = await get_order_for_user(db, order_id=order_id, current_user=current_user)
    return await _serialize_order_with_eta(order)


async def transition_order_status(
    db: AsyncSession,
    *,
    order_id: uuid.UUID,
    current_user: CurrentUser,
    payload: OrderStatusUpdate,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    target = payload.status

    # Lock order row first (matches fixed lock order: orders -> rider_profiles -> dispatch_offers)
    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order", order_id)

    # Enforce ownership & role permissions BEFORE checking state transitions
    _assert_transition_authorized(order, current_user, target)

    current = order.status

    # Strict rejection on self-transitions (Phase C Decision 2)
    if current == target:
        raise ConflictError(
            code="INVALID_STATE_TRANSITION",
            message=f"Order is already in status '{current.value}'.",
            details={"current_status": current.value, "target_status": target.value},
        )

    should_enqueue_dispatch = False
    released_rider_id: uuid.UUID | None = None

    if target == OrderStatus.CANCELLED:
        allowed_from = _CANCEL_ALLOWED_BY_ROLE.get(current_user.role, frozenset())
        if current not in allowed_from:
            raise ConflictError(
                code="CANCELLATION_NOT_ALLOWED",
                message=(
                    f"Role '{current_user.role.value}' cannot cancel an order "
                    f"in status '{current.value}'."
                ),
                details={"current_status": current.value, "role": current_user.role.value},
            )

        # Release rider capacity if a rider was already assigned
        if order.rider_id is not None:
            released_rider_id = order.rider_id
            rider_profile = (
                await db.execute(
                    select(RiderProfile)
                    .where(RiderProfile.user_id == order.rider_id)
                    .with_for_update()
                )
            ).scalar_one()
            if rider_profile.active_order_count > 0:
                rider_profile.active_order_count -= 1

        # Cancel any live PENDING dispatch offer for this order
        await db.execute(
            update(DispatchOffer)
            .where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING,
            )
            .values(status=OfferStatus.CANCELLED, responded_at=now)
        )

        # Unpair any batched sibling order
        if order.batch_id is not None:
            old_batch = order.batch_id
            order.batch_id = None
            await db.execute(
                update(Order)
                .where(Order.batch_id == old_batch, Order.id != order.id)
                .values(batch_id=None)
            )

        order.status = OrderStatus.CANCELLED
        order.cancelled_at = now
        order.cancellation_reason = payload.cancellation_reason
    else:
        # Forward state machine validation
        expected_next = _LEGAL_FORWARD_TRANSITIONS.get(current)
        if expected_next != target:
            raise ConflictError(
                code="INVALID_STATE_TRANSITION",
                message=(
                    f"Cannot transition order from '{current.value}' to '{target.value}'."
                ),
                details={"current_status": current.value, "target_status": target.value},
            )

        if target == OrderStatus.ACCEPTED:
            if order.payment_status != PaymentStatus.SUCCEEDED:
                raise ConflictError(
                    code="PAYMENT_REQUIRED",
                    message="Order cannot be accepted before payment succeeds.",
                    details={"payment_status": order.payment_status.value},
                )
            order.status = OrderStatus.ACCEPTED
            order.accepted_at = now
        elif target == OrderStatus.READY:
            order.status = OrderStatus.READY
            order.ready_at = now
            should_enqueue_dispatch = True
        elif target == OrderStatus.PICKED_UP:
            if order.rider_id is None:
                raise ConflictError(
                    code="RIDER_NOT_ASSIGNED",
                    message="Order has no assigned rider yet.",
                )
            order.status = OrderStatus.PICKED_UP
            order.picked_up_at = now
        elif target == OrderStatus.DELIVERED:
            if order.rider_id is None:
                raise ConflictError(
                    code="RIDER_NOT_ASSIGNED",
                    message="Order has no assigned rider yet.",
                )
            rider_profile = (
                await db.execute(
                    select(RiderProfile)
                    .where(RiderProfile.user_id == order.rider_id)
                    .with_for_update()
                )
            ).scalar_one()
            if rider_profile.active_order_count > 0:
                rider_profile.active_order_count -= 1
            released_rider_id = order.rider_id
            order.status = OrderStatus.DELIVERED
            order.delivered_at = now

    await db.commit()
    await db.refresh(order)

    # Post-commit side effects: cache sync, SSE event, and async dispatch enqueue
    if released_rider_id is not None:
        await remove_rider_active_order(released_rider_id, order.id)
    elif order.rider_id is not None:
        await sync_rider_active_order(order)

    try:
        await publish_order_status_event(order)
    except Exception:
        logger.exception("Failed to publish SSE status event for order_id=%s", order.id)

    if should_enqueue_dispatch:
        try:
            await publish_dispatch_order(
                order.id,
                attempt=0,
                idempotency_suffix="ready",
            )
        except Exception:
            logger.exception("Failed to enqueue initial dispatch for order_id=%s", order.id)

    if released_rider_id is not None:
        await _wake_waiting_ready_orders(db)

    return await _serialize_order_with_eta(order)