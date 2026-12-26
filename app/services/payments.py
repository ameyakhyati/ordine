import hashlib
import hmac
import json
import logging
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.exceptions import NotFoundError, UnauthorizedError, ValidationDomainError
from app.models.order import Order, PaymentStatus
from app.models.webhook_event import WebhookEvent
from app.schemas.payment import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.tracking import publish_order_status_event

logger = logging.getLogger(__name__)


def verify_webhook_signature(raw_body: bytes, signature_header: str | None) -> int:
    """Verify `X-Signature: t=<unix>,v1=<hex>` in memory before touching Postgres."""
    if not signature_header:
        raise UnauthorizedError(
            "Missing X-Signature header.", code="INVALID_WEBHOOK_SIGNATURE"
        )

    parts: dict[str, str] = {}
    for segment in signature_header.split(","):
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()

    raw_ts = parts.get("t")
    provided_sig = parts.get("v1")
    if not raw_ts or not provided_sig:
        raise UnauthorizedError(
            "Malformed X-Signature header. Expected 't=<unix>,v1=<hex>'.",
            code="INVALID_WEBHOOK_SIGNATURE",
        )

    if not raw_ts.isascii() or not provided_sig.isascii():
        raise UnauthorizedError(
            "Invalid webhook signature.", code="INVALID_WEBHOOK_SIGNATURE"
        )

    try:
        timestamp = int(raw_ts)
    except ValueError as exc:
        raise UnauthorizedError(
            "Invalid timestamp in X-Signature header.",
            code="INVALID_WEBHOOK_SIGNATURE",
        ) from exc

    settings = get_settings()
    now_ts = int(time.time())
    if abs(now_ts - timestamp) > settings.webhook_tolerance_seconds:
        raise UnauthorizedError(
            "Webhook timestamp outside allowed replay window.",
            code="WEBHOOK_TIMESTAMP_EXPIRED",
        )

    signed_payload = f"{raw_ts}.".encode("ascii") + raw_body
    expected_sig = hmac.new(
        settings.payment_webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(
        expected_sig.lower().encode("ascii"),
        provided_sig.lower().encode("ascii"),
    ):
        raise UnauthorizedError(
            "Invalid webhook signature.", code="INVALID_WEBHOOK_SIGNATURE"
        )

    return timestamp


def _parse_decimal(raw_value: Any) -> Decimal:
    if raw_value is None or isinstance(raw_value, bool):
        raise ValidationDomainError(
            code="INVALID_PAYMENT_AMOUNT",
            message="Webhook data.amount is required.",
        )
    try:
        parsed = Decimal(str(raw_value))
        if not parsed.is_finite():
            raise InvalidOperation("Non-finite decimal")
        return parsed.quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError) as exc:
        raise ValidationDomainError(
            code="INVALID_PAYMENT_AMOUNT",
            message="Webhook data.amount is not a valid decimal.",
        ) from exc


async def process_payment_webhook(
    db: AsyncSession,
    *,
    raw_body: bytes,
    signature_header: str | None,
) -> PaymentWebhookResponse:
    # Step 1: Edge HMAC + replay freshness verification (zero DB load on invalid traffic)
    verify_webhook_signature(raw_body, signature_header)

    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookPayload.model_validate(raw_json)
    except Exception as exc:
        raise ValidationDomainError(
            code="INVALID_WEBHOOK_PAYLOAD",
            message="Webhook body must be valid JSON with id, type, and data.",
        ) from exc

    # Step 2: Handle unknown valid-signature event types idempotently (Option A)
    if payload.type not in ("payment.succeeded", "payment.failed"):
        stmt = (
            pg_insert(WebhookEvent)
            .values(
                event_id=payload.id,
                event_type=payload.type,
                order_id=None,
                payload=raw_json,
            )
            .on_conflict_do_nothing(index_elements=[WebhookEvent.event_id])
            .returning(WebhookEvent.event_id)
        )
        inserted = (await db.execute(stmt)).scalar_one_or_none()
        await db.commit()
        if inserted is None:
            return PaymentWebhookResponse(status="already_processed", event_id=payload.id)
        logger.warning("Ignored unrecognized signed webhook event_type=%s", payload.type)
        return PaymentWebhookResponse(status="ignored", event_id=payload.id)

    # Step 3: Parse order_id (and amount for succeeded) before locking DB rows
    raw_order_id = payload.data.get("order_id")
    try:
        order_id = uuid.UUID(str(raw_order_id))
    except (ValueError, TypeError) as exc:
        raise ValidationDomainError(
            code="INVALID_ORDER_ID",
            message="Webhook data.order_id must be a valid UUID.",
        ) from exc

    parsed_amount: Decimal | None = None
    if payload.type == "payment.succeeded":
        parsed_amount = _parse_decimal(payload.data.get("amount"))

    # Step 4: Atomic DB transaction — lock order row first to serialize duplicate bursts
    result = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise NotFoundError("Order", order_id)

    insert_stmt = (
        pg_insert(WebhookEvent)
        .values(
            event_id=payload.id,
            event_type=payload.type,
            order_id=order_id,
            payload=raw_json,
        )
        .on_conflict_do_nothing(index_elements=[WebhookEvent.event_id])
        .returning(WebhookEvent.event_id)
    )
    inserted_id = (await db.execute(insert_stmt)).scalar_one_or_none()
    if inserted_id is None:
        await db.rollback()
        return PaymentWebhookResponse(
            status="already_processed",
            event_id=payload.id,
            order_id=str(order_id),
        )

    order_updated = False
    if payload.type == "payment.succeeded":
        assert parsed_amount is not None
        if parsed_amount != order.total:
            expected_total = float(order.total)
            await db.rollback()
            raise ValidationDomainError(
                code="PAYMENT_AMOUNT_MISMATCH",
                message="Payment amount does not match order total.",
                details={
                    "expected_total": expected_total,
                    "received_amount": float(parsed_amount),
                },
            )
        if order.payment_status != PaymentStatus.SUCCEEDED:
            # Decision 5.3: record payment even if order was already CANCELLED (audit trail)
            order.payment_status = PaymentStatus.SUCCEEDED
            order.paid_at = datetime.now(UTC)
            order_updated = True
    elif (
        payload.type == "payment.failed"
        and order.payment_status == PaymentStatus.PENDING
    ):
        # Never downgrade an already-succeeded payment on a late failure event
        order.payment_status = PaymentStatus.FAILED
        order_updated = True

    await db.commit()

    if order_updated:
        await publish_order_status_event(order)

    return PaymentWebhookResponse(
        status="processed",
        event_id=payload.id,
        order_id=str(order_id),
    )