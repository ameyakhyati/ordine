import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt
from jwt.exceptions import InvalidTokenError
from pwdlib import PasswordHash

from app.config import get_settings
from app.exceptions import UnauthorizedError
from app.models.user import UserRole

_password_hasher = PasswordHash.recommended()
# Pre-computed dummy hash to mitigate user-enumeration timing leaks on login
_DUMMY_HASH = _password_hasher.hash("ordine-dummy-timing-password")


def hash_password(password: str) -> str:
    return _password_hasher.hash(password)


def verify_password(plain_password: str, password_hash: str | None) -> bool:
    if not password_hash:
        _password_hasher.verify(plain_password, _DUMMY_HASH)
        return False
    return _password_hasher.verify(plain_password, password_hash)


def create_access_token(user_id: uuid.UUID, role: UserRole) -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "role": role.value,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=settings.jwt_expiry_minutes)).timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> tuple[uuid.UUID, UserRole]:
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
        user_id = uuid.UUID(str(payload["sub"]))
        role = UserRole(str(payload["role"]))
        return user_id, role
    except (InvalidTokenError, ValueError, KeyError) as exc:
        raise UnauthorizedError("Invalid or expired access token.") from exc