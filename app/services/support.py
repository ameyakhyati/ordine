import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from google import genai
from google.genai import types
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser
from app.config import get_settings
from app.models.dispatch_offer import DispatchOffer
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.user import UserRole
from app.schemas.support import SupportAskRequest, SupportAskResponse
from app.services.orders import get_order_for_user
from app.services.routing import estimate_order_eta_minutes
from app.services.tracking import get_rider_coordinates

logger = logging.getLogger(__name__)

_SYSTEM_INSTRUCTION = """You are Ordine's order support assistant.
Strict rules:
1. NEVER invent, guess, or assume an order status, rider assignment, delay cause, or ETA.
2. Always call the provided tools to read real database and Redis data before answering.
3. If an order is not found or the user lacks access, say so clearly without fabricating facts.
4. Keep answers concise, clear, and strictly grounded in the tool outputs."""

_SUPPORT_TOOLS = [
    types.Tool(
        function_declarations=[
            types.FunctionDeclaration(
                name="get_order_details",
                description="Fetch live status, payment status, rider assignment, and classified delay_reason for an order.",
                parameters_json_schema={
                    "type": "object",
                    "properties": {
                        "order_id": {
                            "type": "string",
                            "description": "UUID of the order to inspect.",
                        }
                    },
                    "required": ["order_id"],
                },
            ),
            types.FunctionDeclaration(
                name="get_order_timeline",
                description="Fetch exact lifecycle timestamps and dispatch offer history to explain why an order is late.",
                parameters_json_schema={
                    "type": "object",
                    "properties": {
                        "order_id": {
                            "type": "string",
                            "description": "UUID of the order.",
                        }
                    },
                    "required": ["order_id"],
                },
            ),
            types.FunctionDeclaration(
                name="get_rider_eta",
                description="Fetch live rider GPS coordinates from Redis and current ETA in minutes.",
                parameters_json_schema={
                    "type": "object",
                    "properties": {
                        "order_id": {
                            "type": "string",
                            "description": "UUID of the order.",
                        }
                    },
                    "required": ["order_id"],
                },
            ),
        ]
    )
]


def classify_order_delay(order: Order, now: datetime | None = None) -> str | None:
    """Deterministically classify ops delay reason from real Postgres timestamps."""
    settings = get_settings()
    ref_now = now or datetime.now(UTC)

    # Terminal orders keep any recorded historical delay reason (never falsely labeled "on_time")
    if order.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        return order.delay_reason

    if order.status == OrderStatus.PLACED:
        if order.payment_status != PaymentStatus.SUCCEEDED:
            age_min = (ref_now - order.created_at).total_seconds() / 60.0
            if age_min > settings.delay_payment_pending_minutes:
                return "payment_pending"
            return "on_time"
        paid_anchor = order.paid_at or order.created_at
        if (ref_now - paid_anchor).total_seconds() / 60.0 > settings.delay_restaurant_accept_minutes:
            return "restaurant_accept_delay"
        return "on_time"

    if order.status == OrderStatus.ACCEPTED:
        anchor = order.accepted_at or order.created_at
        if (ref_now - anchor).total_seconds() / 60.0 > settings.delay_restaurant_prep_minutes:
            return "restaurant_prep_delay"
        return "on_time"

    if order.status == OrderStatus.READY:
        if order.rider_id is None:
            # Preserve an explicit dispatch-exhaustion flag instead of overwriting with "on_time"
            if order.delay_reason == "no_riders_available":
                return "no_riders_available"
            anchor = order.ready_at or order.created_at
            if (ref_now - anchor).total_seconds() / 60.0 > settings.delay_no_riders_minutes:
                return "no_riders_available"
            return "on_time"
        pickup_anchor = order.assigned_at or order.ready_at or order.created_at
        if (ref_now - pickup_anchor).total_seconds() / 60.0 > settings.delay_rider_pickup_minutes:
            return "rider_pickup_delay"
        return "on_time"

    if order.status == OrderStatus.PICKED_UP:
        anchor = order.picked_up_at or order.created_at
        if (ref_now - anchor).total_seconds() / 60.0 > settings.delay_rider_transit_minutes:
            return "rider_transit_delay"
        return "on_time"

    return "on_time"


async def _resolve_default_order_id(
    db: AsyncSession, current_user: CurrentUser
) -> uuid.UUID | None:
    """If caller omits order_id, look up the user's most recent order."""
    if current_user.role == UserRole.CUSTOMER:
        stmt = (
            select(Order.id)
            .where(Order.customer_id == current_user.id)
            .order_by(Order.created_at.desc())
            .limit(1)
        )
    elif current_user.role == UserRole.RESTAURANT:
        stmt = (
            select(Order.id)
            .where(Order.restaurant_id == current_user.id)
            .order_by(Order.created_at.desc())
            .limit(1)
        )
    elif current_user.role == UserRole.RIDER:
        stmt = (
            select(Order.id)
            .where(Order.rider_id == current_user.id)
            .order_by(Order.created_at.desc())
            .limit(1)
        )
    else:
        return None
    return (await db.execute(stmt)).scalar_one_or_none()


async def _execute_tool(
    db: AsyncSession,
    *,
    current_user: CurrentUser,
    tool_name: str,
    args: dict[str, Any],
    fallback_order_id: uuid.UUID | None,
) -> tuple[dict[str, Any], Order | None, str | None, float | None]:
    raw_oid = args.get("order_id") or (str(fallback_order_id) if fallback_order_id else None)
    if not raw_oid:
        return {"error": "No order_id provided and no recent order found."}, None, None, None

    try:
        order_uuid = uuid.UUID(str(raw_oid))
    except ValueError:
        return {"error": f"Invalid order_id format: {raw_oid}"}, None, None, None

    try:
        order = await get_order_for_user(
            db, order_id=order_uuid, current_user=current_user
        )
    except Exception as exc:
        return {"error": str(exc)}, None, None, None

    now = datetime.now(UTC)
    delay_reason = classify_order_delay(order, now)
    if (
        order.status not in (OrderStatus.DELIVERED, OrderStatus.CANCELLED)
        and order.delay_reason != delay_reason
    ):
        order.delay_reason = delay_reason
        await db.commit()

    if tool_name == "get_order_details":
        return (
            {
                "order_id": str(order.id),
                "status": order.status.value,
                "payment_status": order.payment_status.value,
                "total": float(order.total),
                "rider_assigned": order.rider_id is not None,
                "rider_id": str(order.rider_id) if order.rider_id else None,
                "batch_id": str(order.batch_id) if order.batch_id else None,
                "delay_reason": delay_reason,
                "cancellation_reason": order.cancellation_reason,
            },
            order,
            delay_reason,
            None,
        )

    if tool_name == "get_order_timeline":
        offers = (
            await db.execute(
                select(DispatchOffer)
                .where(DispatchOffer.order_id == order.id)
                .order_by(DispatchOffer.created_at.asc())
            )
        ).scalars().all()
        return (
            {
                "order_id": str(order.id),
                "status": order.status.value,
                "delay_reason": delay_reason,
                "timestamps": {
                    "created_at": order.created_at.isoformat(),
                    "paid_at": order.paid_at.isoformat() if order.paid_at else None,
                    "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
                    "ready_at": order.ready_at.isoformat() if order.ready_at else None,
                    "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
                    "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
                    "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
                    "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
                },
                "dispatch_offers_count": len(offers),
                "expired_offers_count": sum(1 for o in offers if o.status.value == "EXPIRED"),
                "minutes_since_created": round((now - order.created_at).total_seconds() / 60.0, 1),
            },
            order,
            delay_reason,
            None,
        )

    if tool_name == "get_rider_eta":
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
        return (
            {
                "order_id": str(order.id),
                "status": order.status.value,
                "rider_assigned": order.rider_id is not None,
                "rider_location": (
                    {"lat": rider_lat, "lng": rider_lng}
                    if rider_lat is not None and rider_lng is not None
                    else None
                ),
                "eta_minutes": eta,
            },
            order,
            delay_reason,
            eta,
        )

    return {"error": f"Unknown tool: {tool_name}"}, order, delay_reason, None


def _build_grounded_fallback(
    *,
    details: dict[str, Any],
    eta_info: dict[str, Any],
) -> str:
    if "error" in details:
        return f"I could not verify that order: {details['error']}"
    status = details["status"]
    delay = details.get("delay_reason")
    if status == OrderStatus.DELIVERED.value:
        return f"Order {details['order_id']} has been DELIVERED."
    if status == OrderStatus.CANCELLED.value:
        reason = details.get("cancellation_reason")
        reason_text = f" Reason: {reason}." if reason else ""
        return f"Order {details['order_id']} was CANCELLED.{reason_text}"

    eta = eta_info.get("eta_minutes")
    rider_text = "A rider is assigned." if details["rider_assigned"] else "No rider is assigned yet."
    eta_text = f" Estimated ETA: {eta} minutes." if eta is not None else ""
    delay_text = (
        f" Current delay classification: {delay}."
        if delay and delay != "on_time"
        else " The order is currently on time."
    )
    return (
        f"Order {details['order_id']} is currently {status} "
        f"(payment: {details['payment_status']}). {rider_text}{eta_text}{delay_text}"
    )


async def ask_support(
    db: AsyncSession,
    *,
    current_user: CurrentUser,
    payload: SupportAskRequest,
) -> SupportAskResponse:
    settings = get_settings()
    target_order_id = payload.order_id or await _resolve_default_order_id(db, current_user)

    tools_called: list[str] = []
    observed_order: Order | None = None
    observed_delay: str | None = None
    observed_eta: float | None = None

    # Offline / missing-API-key deterministic grounded fallback (never fabricates status)
    if not settings.gemini_api_key:
        details, observed_order, observed_delay, _ = await _execute_tool(
            db,
            current_user=current_user,
            tool_name="get_order_details",
            args={},
            fallback_order_id=target_order_id,
        )
        eta_info, _, _, observed_eta = await _execute_tool(
            db,
            current_user=current_user,
            tool_name="get_rider_eta",
            args={},
            fallback_order_id=target_order_id,
        )
        tools_called = ["get_order_details", "get_rider_eta"]
        return SupportAskResponse(
            answer=_build_grounded_fallback(details=details, eta_info=eta_info),
            order_id=observed_order.id if observed_order else target_order_id,
            order_status=observed_order.status.value if observed_order else None,
            delay_reason=observed_delay,
            eta_minutes=observed_eta,
            tools_called=tools_called,
        )

    user_prompt = payload.question
    if target_order_id is not None:
        user_prompt = f"Order ID: {target_order_id}\nCustomer question: {payload.question}"

    contents: list[types.Content] = [
        types.Content(role="user", parts=[types.Part.from_text(text=user_prompt)])
    ]
    config = types.GenerateContentConfig(
        system_instruction=_SYSTEM_INSTRUCTION,
        tools=_SUPPORT_TOOLS,
        temperature=0.1,
    )

    client = genai.Client(api_key=settings.gemini_api_key)
    final_answer: str | None = None

    try:
        for _ in range(4):
            response = await client.aio.models.generate_content(
                model=settings.llm_model,
                contents=contents,
                config=config,
            )
            function_calls = response.function_calls or []
            if not function_calls:
                # Only accept LLM text if it actually called at least one grounding tool
                if tools_called:
                    final_answer = (response.text or "").strip()
                else:
                    logger.warning("Discarding ungrounded LLM response (0 tool calls).")
                    final_answer = None
                break

            if response.candidates and response.candidates[0].content:
                contents.append(response.candidates[0].content)

            tool_response_parts: list[types.Part] = []
            for fc in function_calls:
                tools_called.append(fc.name)
                tool_result, order_obj, delay_str, eta_val = await _execute_tool(
                    db,
                    current_user=current_user,
                    tool_name=fc.name,
                    args=dict(fc.args or {}),
                    fallback_order_id=target_order_id,
                )
                if order_obj is not None:
                    observed_order = order_obj
                if delay_str is not None:
                    observed_delay = delay_str
                if eta_val is not None:
                    observed_eta = eta_val

                tool_response_parts.append(
                    types.Part.from_function_response(
                        name=fc.name,
                        response=tool_result,
                    )
                )

            contents.append(types.Content(role="user", parts=tool_response_parts))
    except Exception as exc:
        logger.warning("Gemini support call failed, falling back to grounded tool summary: %s", exc)
        final_answer = None

    # If LLM failed, hit round limit, or answered without calling tools, use deterministic tool summary
    if not final_answer or (observed_order is None and target_order_id is not None):
        details, fetched_order, fetched_delay, _ = await _execute_tool(
            db,
            current_user=current_user,
            tool_name="get_order_details",
            args={},
            fallback_order_id=observed_order.id if observed_order else target_order_id,
        )
        eta_info, _, _, fetched_eta = await _execute_tool(
            db,
            current_user=current_user,
            tool_name="get_rider_eta",
            args={},
            fallback_order_id=observed_order.id if observed_order else target_order_id,
        )
        if fetched_order is not None:
            observed_order = fetched_order
        if fetched_delay is not None:
            observed_delay = fetched_delay
        if fetched_eta is not None:
            observed_eta = fetched_eta
        if "get_order_details" not in tools_called:
            tools_called.append("get_order_details")
        if "get_rider_eta" not in tools_called:
            tools_called.append("get_rider_eta")
        final_answer = _build_grounded_fallback(details=details, eta_info=eta_info)

    return SupportAskResponse(
        answer=final_answer,
        order_id=observed_order.id if observed_order else target_order_id,
        order_status=observed_order.status.value if observed_order else None,
        delay_reason=observed_delay,
        eta_minutes=observed_eta,
        tools_called=tools_called,
    )