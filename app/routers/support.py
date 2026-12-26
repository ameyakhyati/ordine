from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import CurrentUser, get_current_user
from app.auth.rate_limit import rate_limit_user
from app.database import get_db
from app.schemas.support import SupportAskRequest, SupportAskResponse
from app.services.support import ask_support

router = APIRouter(prefix="/api/support", tags=["Support"])


@router.post(
    "/ask",
    response_model=SupportAskResponse,
    dependencies=[
        Depends(rate_limit_user("support_ask", "rate_limit_support_per_min"))
    ],
)
async def post_support_ask(
    payload: SupportAskRequest,
    current_user: CurrentUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    return await ask_support(db, current_user=current_user, payload=payload)