from typing import Any

from pydantic import BaseModel, Field


class PaymentWebhookPayload(BaseModel):
    id: str = Field(min_length=1, max_length=255)
    type: str = Field(min_length=1, max_length=100)
    data: dict[str, Any] = Field(default_factory=dict)


class PaymentWebhookResponse(BaseModel):
    status: str
    event_id: str
    order_id: str | None = None