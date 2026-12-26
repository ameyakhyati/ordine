import hmac

from fastapi import APIRouter, Depends, Header
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.jwt import decode_access_token
from app.config import get_settings
from app.database import get_db
from app.exceptions import AppError, UnauthorizedError
from app.models.user import UserRole
from app.redis_client import get_redis
from app.schemas.common import HealthResponse
from app.services.dispatch import sweep_stranded_orders

router = APIRouter(tags=["Health"])


@router.get("/health", response_model=HealthResponse)
async def health_check(db: AsyncSession = Depends(get_db)) -> HealthResponse:
    db_ok = False
    redis_ok = False

    try:
        await db.execute(text("SELECT 1"))
        db_ok = True
    except Exception:
        db_ok = False

    try:
        redis = get_redis()
        redis_ok = bool(await redis.ping())
    except Exception:
        redis_ok = False

    if not (db_ok and redis_ok):
        raise AppError(
            status_code=503,
            code="SERVICE_UNAVAILABLE",
            message="One or more backing services are unavailable.",
            details={
                "database": "ok" if db_ok else "error",
                "redis": "ok" if redis_ok else "error",
            },
        )

    return HealthResponse(status="ok", database="ok", redis="ok")


@router.get("/api/internal/dispatch-sweep")
async def run_dispatch_sweep(
    authorization: str | None = Header(default=None),
    db: AsyncSession = Depends(get_db),
) -> dict[str, int]:
    settings = get_settings()
    token = (
        authorization.removeprefix("Bearer ").strip()
        if authorization and authorization.startswith("Bearer ")
        else ""
    )
    authorized = False
    if (
        settings.cron_secret
        and token
        and hmac.compare_digest(
            token.encode("utf-8"),
            settings.cron_secret.encode("utf-8"),
        )
    ):
        authorized = True
    elif token:
        try:
            _, role = decode_access_token(token)
            authorized = role == UserRole.ADMIN
        except Exception:
            authorized = False

    if not authorized:
        raise UnauthorizedError("Valid CRON_SECRET or admin token required.")

    return await sweep_stranded_orders(db)