import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    model_validator,
)

from app.models.order import OrderStatus, PaymentStatus

MAX_ORDER_TOTAL = Decimal("99999999.99")
MIN_ORDER_TOTAL = Decimal("0.01")

JsonDecimal = Annotated[
    Decimal,
    PlainSerializer(lambda v: float(v), return_type=float, when_used="json"),
]


class OrderItemIn(BaseModel):
    model_config = ConfigDict(extra="allow")

    name: str = Field(min_length=1, max_length=200)
    qty: int = Field(default=1, ge=1, le=100)
    unit_price: Decimal | None = Field(
        default=None,
        ge=Decimal("0"),
        le=Decimal("999999.99"),
        allow_inf_nan=False,
    )

    @model_validator(mode="before")
    @classmethod
    def accept_item_aliases(cls, data: Any) -> Any:
        if isinstance(data, dict):
            normalized = dict(data)
            if normalized.get("unit_price") is None and "price" in normalized:
                normalized["unit_price"] = normalized.pop("price")
            if normalized.get("qty") is None and "quantity" in normalized:
                normalized["qty"] = normalized.pop("quantity")
            return normalized
        return data


class OrderCreate(BaseModel):
    restaurant_id: uuid.UUID
    items: list[OrderItemIn] = Field(min_length=1, max_length=100)
    total: Decimal | None = Field(
        default=None,
        ge=MIN_ORDER_TOTAL,
        le=MAX_ORDER_TOTAL,
        allow_inf_nan=False,
    )
    dropoff_lat: float = Field(ge=-85.0, le=85.0, allow_inf_nan=False)
    dropoff_lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)

    @model_validator(mode="before")
    @classmethod
    def extract_nested_dropoff(cls, data: Any) -> Any:
        if isinstance(data, dict):
            normalized = dict(data)
            dropoff = normalized.get("dropoff")
            if isinstance(dropoff, dict):
                if "dropoff_lat" not in normalized and "lat" in dropoff:
                    normalized["dropoff_lat"] = dropoff["lat"]
                if "dropoff_lng" not in normalized and "lng" in dropoff:
                    normalized["dropoff_lng"] = dropoff["lng"]
            return normalized
        return data

    @model_validator(mode="after")
    def validate_and_resolve_total(self) -> "OrderCreate":
        items_have_prices = all(item.unit_price is not None for item in self.items)
        if items_have_prices:
            computed = sum(
                (item.unit_price * item.qty for item in self.items if item.unit_price is not None),
                Decimal("0.00"),
            ).quantize(Decimal("0.01"))
            if computed < MIN_ORDER_TOTAL or computed > MAX_ORDER_TOTAL:
                raise ValueError(
                    f"Computed order total must be between {MIN_ORDER_TOTAL} and {MAX_ORDER_TOTAL}."
                )
            if self.total is None:
                self.total = computed
            else:
                provided = self.total.quantize(Decimal("0.01"))
                if provided != computed:
                    raise ValueError(
                        f"Provided total ({provided}) does not match item sum ({computed})."
                    )
                self.total = provided
        else:
            if self.total is None:
                raise ValueError(
                    "total is required when items do not all include unit_price."
                )
            resolved = self.total.quantize(Decimal("0.01"))
            if resolved < MIN_ORDER_TOTAL or resolved > MAX_ORDER_TOTAL:
                raise ValueError(
                    f"Order total must be between {MIN_ORDER_TOTAL} and {MAX_ORDER_TOTAL}."
                )
            self.total = resolved
        return self


class OrderStatusUpdate(BaseModel):
    status: OrderStatus
    cancellation_reason: str | None = Field(default=None, max_length=255)

    @model_validator(mode="before")
    @classmethod
    def accept_reason_alias(cls, data: Any) -> Any:
        if isinstance(data, dict):
            normalized = dict(data)
            if "cancellation_reason" not in normalized and "reason" in normalized:
                normalized["cancellation_reason"] = normalized["reason"]
            return normalized
        return data


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    customer_id: uuid.UUID
    restaurant_id: uuid.UUID
    rider_id: uuid.UUID | None = None
    batch_id: uuid.UUID | None = None
    status: OrderStatus
    payment_status: PaymentStatus
    total: JsonDecimal
    items: list[dict[str, Any]]
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    cancellation_reason: str | None = None
    delay_reason: str | None = None
    created_at: datetime
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    eta_minutes: float | None = None