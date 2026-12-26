import uuid
from typing import Any

from pydantic import BaseModel, Field, model_validator


class SupportAskRequest(BaseModel):
    order_id: uuid.UUID | None = None
    question: str = Field(min_length=1, max_length=1000)

    @model_validator(mode="before")
    @classmethod
    def accept_message_alias(cls, data: Any) -> Any:
        if isinstance(data, dict):
            normalized = dict(data)
            if "question" not in normalized and "message" in normalized:
                normalized["question"] = normalized["message"]
            return normalized
        return data


class SupportAskResponse(BaseModel):
    answer: str
    order_id: uuid.UUID | None = None
    order_status: str | None = None
    delay_reason: str | None = None
    eta_minutes: float | None = None
    tools_called: list[str] = Field(default_factory=list)