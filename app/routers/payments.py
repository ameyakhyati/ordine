from fastapi import APIRouter, Depends, Header, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.schemas.common import ErrorResponse
from app.schemas.payment import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.payments import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])

_WEBHOOK_OPENAPI_EXTRA = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": PaymentWebhookPayload.model_json_schema(),
                "example": {
                    "id": "evt_123456",
                    "type": "payment.succeeded",
                    "data": {
                        "order_id": "00000000-0000-0000-0000-000000000000",
                        "amount": 250.0,
                    },
                },
            }
        },
    }
}


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    openapi_extra=_WEBHOOK_OPENAPI_EXTRA,
    responses={
        401: {"model": ErrorResponse, "description": "Invalid or expired X-Signature"},
        404: {"model": ErrorResponse, "description": "Order not found"},
    },
)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(
        default=None,
        alias="X-Signature",
        description='Signed header in the format `t=<unix_seconds>,v1=<hex_hmac_sha256>`.',
    ),
    db: AsyncSession = Depends(get_db),
) -> PaymentWebhookResponse:
    # Always read exact raw bytes before JSON parsing for HMAC verification
    raw_body = await request.body()
    return await process_payment_webhook(
        db,
        raw_body=raw_body,
        signature_header=x_signature,
    )