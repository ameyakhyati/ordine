import random
import time

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.jwt import create_access_token, hash_password, verify_password
from app.exceptions import ConflictError, ForbiddenError, UnauthorizedError
from app.models.user import RestaurantProfile, RiderProfile, User, UserRole
from app.redis_client import RIDERS_GEO_KEY, RIDERS_LAST_SEEN_KEY, get_redis
from app.schemas.auth import LoginRequest, RegisterRequest
from app.schemas.eval import (
    EvalActorOut,
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderOut,
)


def _clamp_lat(lat: float) -> float:
    return max(-85.0, min(85.0, lat))  # Redis GEO valid latitude range is ±85.05112878


def _clamp_lng(lng: float) -> float:
    return max(-180.0, min(180.0, lng))


def _jitter_coords(lat: float, lng: float, spread_deg: float = 0.002) -> tuple[float, float]:
    """Offset actors slightly (~200m) around `near` so nearest-rider tests have distinct distances."""
    return (
        _clamp_lat(lat + random.uniform(-spread_deg, spread_deg)),
        _clamp_lng(lng + random.uniform(-spread_deg, spread_deg)),
    )


async def register_user(db: AsyncSession, payload: RegisterRequest) -> tuple[User, str]:
    # Decision 4.1: never allow public self-registration as admin
    if payload.role == UserRole.ADMIN:
        raise ForbiddenError(
            "Admin accounts cannot be self-registered. Use the admin bootstrap script."
        )

    normalized_email = str(payload.email).strip().lower()
    user = User(
        role=payload.role,
        name=payload.name.strip(),
        email=normalized_email,
        password_hash=hash_password(payload.password),
    )

    try:
        db.add(user)
        await db.flush()

        if payload.role == UserRole.RIDER:
            db.add(RiderProfile(user_id=user.id, capacity=payload.capacity, is_active=True))
        elif payload.role == UserRole.RESTAURANT:
            assert payload.lat is not None and payload.lng is not None
            db.add(
                RestaurantProfile(
                    user_id=user.id,
                    lat=_clamp_lat(payload.lat),
                    lng=_clamp_lng(payload.lng),
                )
            )

        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise ConflictError(
            code="EMAIL_ALREADY_EXISTS",
            message="An account with this email already exists.",
            details={"email": normalized_email},
        ) from exc

    # If a newly registered rider supplied initial coords, seed Redis after commit
    if payload.role == UserRole.RIDER and payload.lat is not None and payload.lng is not None:
        redis = get_redis()
        now_ts = time.time()
        async with redis.pipeline(transaction=False) as pipe:
            pipe.geoadd(
                RIDERS_GEO_KEY,
                (_clamp_lng(payload.lng), _clamp_lat(payload.lat), str(user.id)),
            )
            pipe.zadd(RIDERS_LAST_SEEN_KEY, {str(user.id): now_ts})
            await pipe.execute()

    token = create_access_token(user.id, user.role)
    return user, token


async def authenticate_user(db: AsyncSession, payload: LoginRequest) -> tuple[User, str]:
    normalized_email = str(payload.email).strip().lower()
    result = await db.execute(select(User).where(User.email == normalized_email))
    user = result.scalar_one_or_none()

    if user is None or not verify_password(payload.password, user.password_hash):
        raise UnauthorizedError("Invalid email or password.")

    token = create_access_token(user.id, user.role)
    return user, token


async def create_eval_actors(
    db: AsyncSession, payload: EvalActorsRequest
) -> EvalActorsResponse:
    rider_records: list[tuple[User, int, float, float]] = []
    restaurant_users: list[User] = []
    customer_users: list[User] = []

    for i in range(payload.riders):
        user = User(role=UserRole.RIDER, name=f"Eval Rider {i + 1}")
        db.add(user)
        lat, lng = _jitter_coords(payload.near.lat, payload.near.lng)
        rider_records.append((user, payload.rider_capacity, lat, lng))

    for i in range(payload.restaurants):
        user = User(role=UserRole.RESTAURANT, name=f"Eval Restaurant {i + 1}")
        db.add(user)
        restaurant_users.append(user)

    for i in range(payload.customers):
        user = User(role=UserRole.CUSTOMER, name=f"Eval Customer {i + 1}")
        db.add(user)
        customer_users.append(user)

    # Flush once to materialize UUID primary keys, then attach 1-to-1 profiles
    await db.flush()

    for user, capacity, _, _ in rider_records:
        db.add(RiderProfile(user_id=user.id, capacity=capacity, is_active=True))

    for user in restaurant_users:
        lat, lng = _jitter_coords(payload.near.lat, payload.near.lng)
        db.add(RestaurantProfile(user_id=user.id, lat=lat, lng=lng))

    await db.commit()

    # Post-commit: seed initial rider locations in Redis GEO + last_seen in one pipeline
    if rider_records:
        redis = get_redis()
        now_ts = time.time()
        geo_values: list[float | str] = []
        last_seen_map: dict[str, float] = {}
        for user, _, lat, lng in rider_records:
            uid = str(user.id)
            geo_values.extend([lng, lat, uid])  # Redis GEO order: lng, lat, member
            last_seen_map[uid] = now_ts

        async with redis.pipeline(transaction=False) as pipe:
            pipe.geoadd(RIDERS_GEO_KEY, geo_values)
            pipe.zadd(RIDERS_LAST_SEEN_KEY, last_seen_map)
            await pipe.execute()

    return EvalActorsResponse(
        riders=[
            EvalRiderOut(
                id=user.id,
                token=create_access_token(user.id, UserRole.RIDER),
                capacity=capacity,
            )
            for user, capacity, _, _ in rider_records
        ],
        restaurants=[
            EvalActorOut(
                id=user.id,
                token=create_access_token(user.id, UserRole.RESTAURANT),
            )
            for user in restaurant_users
        ],
        customers=[
            EvalActorOut(
                id=user.id,
                token=create_access_token(user.id, UserRole.CUSTOMER),
            )
            for user in customer_users
        ],
    )