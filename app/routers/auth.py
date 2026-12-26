from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser, get_current_user
from app.auth.rate_limit import enforce_rate_limit
from app.config import get_settings
from app.database import get_db
from app.schemas.auth import AuthResponse, LoginRequest, RegisterRequest, UserPublic
from app.services.actors import authenticate_user, register_user

router = APIRouter(prefix="/api/auth", tags=["Auth"])


@router.post(
    "/register",
    response_model=AuthResponse,
    status_code=status.HTTP_201_CREATED,
)
async def register(
    payload: RegisterRequest,
    db: AsyncSession = Depends(get_db),
) -> AuthResponse:
    settings = get_settings()
    await enforce_rate_limit(
        scope="auth_register",
        identifier=str(payload.email).strip().lower(),
        limit=settings.rate_limit_auth_per_min,
    )
    user, token = await register_user(db, payload)
    return AuthResponse(access_token=token, user=UserPublic.model_validate(user))


@router.post("/login", response_model=AuthResponse)
async def login(
    payload: LoginRequest,
    db: AsyncSession = Depends(get_db),
) -> AuthResponse:
    settings = get_settings()
    # Decision 4.3: key unauthenticated login limiter by normalized email
    await enforce_rate_limit(
        scope="auth_login",
        identifier=str(payload.email).strip().lower(),
        limit=settings.rate_limit_auth_per_min,
    )
    user, token = await authenticate_user(db, payload)
    return AuthResponse(access_token=token, user=UserPublic.model_validate(user))


@router.get("/me")
async def get_me(current_user: CurrentUser = Depends(get_current_user)) -> dict[str, str]:
    return {"id": str(current_user.id), "role": current_user.role.value}