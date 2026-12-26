import uuid
from typing import Annotated, Literal

from email_validator import EmailNotValidError, validate_email
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from app.models.user import UserRole


def _validate_email_address(value: str) -> str:
    try:
        info = validate_email(
            value,
            check_deliverability=False,
            test_environment=True,
        )
    except EmailNotValidError as exc:
        raise ValueError(str(exc)) from exc
    return info.normalized


ValidEmail = Annotated[str, AfterValidator(_validate_email_address)]


class RegisterRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    email: ValidEmail
    password: str = Field(min_length=8, max_length=128)
    role: UserRole
    # Optional role-specific fields
    capacity: int = Field(default=2, ge=1, le=20)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_role_fields(self) -> "RegisterRequest":
        if self.role == UserRole.RESTAURANT and (self.lat is None or self.lng is None):
            raise ValueError("Restaurant accounts require both lat and lng.")
        if (self.lat is None) != (self.lng is None):
            raise ValueError("lat and lng must either both be provided or both omitted.")
        return self


class LoginRequest(BaseModel):
    email: ValidEmail
    password: str = Field(min_length=1, max_length=128)


class UserPublic(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    role: UserRole
    name: str
    email: str | None = None


class AuthResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    user: UserPublic