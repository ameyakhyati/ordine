import uuid
from datetime import datetime

from pydantic import BaseModel, Field, model_validator


class RiderLocationUpdate(BaseModel):
    lat: float = Field(ge=-85.0, le=85.0)
    lng: float = Field(ge=-180.0, le=180.0)


class RiderLocationResponse(BaseModel):
    rider_id: uuid.UUID
    lat: float
    lng: float
    recorded_at: datetime
    active_orders_notified: int


class RiderShiftUpdate(BaseModel):
    is_active: bool
    lat: float | None = Field(default=None, ge=-85.0, le=85.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_paired_coords(self) -> "RiderShiftUpdate":
        if (self.lat is None) != (self.lng is None):
            raise ValueError("lat and lng must either both be provided or both omitted.")
        return self


class RiderShiftResponse(BaseModel):
    rider_id: uuid.UUID
    is_active: bool
    active_order_count: int
    declined_offer_count: int = 0


class RiderOfferItem(BaseModel):
    offer_id: uuid.UUID
    order_id: uuid.UUID


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: uuid.UUID
    order_id: uuid.UUID
    rider_id: uuid.UUID
    batch_id: uuid.UUID | None = None
    active_order_count: int
    status: str = "ACCEPTED"