import uuid
from typing import Any

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser, get_current_user, require_roles
from app.auth.jwt import decode_access_token
from app.auth.rate_limit import rate_limit_user
from app.database import AsyncSessionLocal, get_db
from app.exceptions import UnauthorizedError
from app.models.user import UserRole
from app.schemas.order import OrderCreate, OrderResponse, OrderStatusUpdate
from app.services.orders import (
    create_order,
    get_order_for_user,
    get_order_response,
    transition_order_status,
)
from app.services.tracking import build_order_snapshot, stream_order_tracking

router = APIRouter(prefix="/api/orders", tags=["Orders"])
_optional_bearer = HTTPBearer(auto_error=False)


async def _get_sse_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(_optional_bearer),
    token: str | None = Query(default=None),
) -> CurrentUser:
    raw_token: str | None = None
    if credentials is not None and credentials.scheme.lower() == "bearer":
        raw_token = credentials.credentials
    elif token:
        raw_token = token

    if not raw_token:
        raise UnauthorizedError("Missing Bearer token or ?token= query parameter.")

    user_id, role = decode_access_token(raw_token)
    return CurrentUser(id=user_id, role=role)


@router.post(
    "",
    response_model=OrderResponse,
    status_code=201,
    dependencies=[Depends(rate_limit_user("orders_create", "rate_limit_orders_per_min"))],
)
async def post_order(
    payload: OrderCreate,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    current_user: CurrentUser = Depends(require_roles(UserRole.CUSTOMER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> JSONResponse:
    status_code, body = await create_order(
        db,
        current_user=current_user,
        payload=payload,
        idempotency_key=idempotency_key,
    )
    return JSONResponse(status_code=status_code, content=body)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID,
    current_user: CurrentUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    return await get_order_response(db, order_id=order_id, current_user=current_user)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def post_order_status(
    order_id: uuid.UUID,
    payload: OrderStatusUpdate,
    current_user: CurrentUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    return await transition_order_status(
        db,
        order_id=order_id,
        current_user=current_user,
        payload=payload,
    )


@router.get("/{order_id}/track")
async def track_order(
    order_id: uuid.UUID,
    current_user: CurrentUser = Depends(_get_sse_user),
) -> StreamingResponse:
    # 1. Verify order exists and user has access BEFORE returning a 200 SSE stream
    async with AsyncSessionLocal() as db:
        await get_order_for_user(db, order_id=order_id, current_user=current_user)

    # 2. Called inside stream_order_tracking AFTER pubsub.subscribe(channel),
    #    closing the DB session immediately before the long-lived stream loop starts
    async def _load_snapshot() -> dict[str, Any]:
        async with AsyncSessionLocal() as db:
            order = await get_order_for_user(
                db, order_id=order_id, current_user=current_user
            )
            return await build_order_snapshot(order)

    return StreamingResponse(
        stream_order_tracking(order_id, snapshot_loader=_load_snapshot),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )