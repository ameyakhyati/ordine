from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
from app.services.actors import create_eval_actors

router = APIRouter(prefix="/api/eval", tags=["Eval"])


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    response_model_exclude_none=True,
)
async def eval_create_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    return await create_eval_actors(db, payload)