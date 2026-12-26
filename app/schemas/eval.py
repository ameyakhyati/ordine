import uuid

from pydantic import BaseModel, Field


class NearCoords(BaseModel):
    lat: float = Field(ge=-85.0, le=85.0, allow_inf_nan=False)
    lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=1000)
    near: NearCoords
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderOut(BaseModel):
    id: uuid.UUID
    token: str
    capacity: int


class EvalActorOut(BaseModel):
    id: uuid.UUID
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalActorOut]
    customers: list[EvalActorOut]