import uuid

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser, require_roles
from app.auth.rate_limit import rate_limit_user
from app.database import get_db
from app.exceptions import ForbiddenError
from app.models.user import UserRole
from app.schemas.rider import (
    AcceptOfferResponse,
    RiderLocationResponse,
    RiderLocationUpdate,
    RiderOffersResponse,
    RiderShiftResponse,
    RiderShiftUpdate,
)
from app.services.dispatch import accept_offer, list_rider_offers
from app.services.locations import record_rider_location, set_rider_shift

router = APIRouter(prefix="/api/riders", tags=["Riders"])


def _assert_rider_access(current_user: CurrentUser, rider_id: uuid.UUID) -> None:
    if current_user.role == UserRole.ADMIN:
        return
    if current_user.id != rider_id:
        raise ForbiddenError("Riders may only act on their own profile and offers.")


@router.post(
    "/{rider_id}/location",
    response_model=RiderLocationResponse,
    dependencies=[
        Depends(rate_limit_user("rider_location", "rate_limit_location_per_min"))
    ],
)
async def post_rider_location(
    rider_id: uuid.UUID,
    payload: RiderLocationUpdate,
    current_user: CurrentUser = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
) -> RiderLocationResponse:
    _assert_rider_access(current_user, rider_id)
    return await record_rider_location(rider_id, payload)


@router.post("/{rider_id}/shift", response_model=RiderShiftResponse)
async def post_rider_shift(
    rider_id: uuid.UUID,
    payload: RiderShiftUpdate,
    current_user: CurrentUser = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderShiftResponse:
    _assert_rider_access(current_user, rider_id)
    return await set_rider_shift(db, rider_id=rider_id, payload=payload)


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers(
    rider_id: uuid.UUID,
    current_user: CurrentUser = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    _assert_rider_access(current_user, rider_id)
    return await list_rider_offers(db, rider_id=rider_id)


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    response_model=AcceptOfferResponse,
)
async def post_accept_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    current_user: CurrentUser = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    _assert_rider_access(current_user, rider_id)
    return await accept_offer(db, rider_id=rider_id, offer_id=offer_id)