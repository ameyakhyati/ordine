import uuid
from collections.abc import Callable
from dataclasses import dataclass

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.auth.jwt import decode_access_token
from app.exceptions import ForbiddenError, UnauthorizedError
from app.models.user import UserRole

_bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True, slots=True)
class CurrentUser:
    id: uuid.UUID
    role: UserRole


async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
) -> CurrentUser:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise UnauthorizedError("Missing Bearer authorization token.")
    user_id, role = decode_access_token(credentials.credentials)
    return CurrentUser(id=user_id, role=role)


def require_roles(*allowed_roles: UserRole) -> Callable[..., CurrentUser]:
    allowed = frozenset(allowed_roles)

    async def _guard(
        current_user: CurrentUser = Depends(get_current_user),
    ) -> CurrentUser:
        if current_user.role not in allowed:
            raise ForbiddenError(
                f"Role '{current_user.role.value}' is not permitted for this action."
            )
        return current_user

    return _guard