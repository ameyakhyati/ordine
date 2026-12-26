from typing import Any


class AppError(Exception):
    def __init__(
        self,
        *,
        status_code: int,
        code: str,
        message: str,
        details: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
        self.headers = headers


class UnauthorizedError(AppError):
    def __init__(
        self, message: str = "Authentication required.", code: str = "UNAUTHORIZED"
    ) -> None:
        super().__init__(status_code=401, code=code, message=message)


class ForbiddenError(AppError):
    def __init__(
        self, message: str = "Insufficient permissions.", code: str = "FORBIDDEN"
    ) -> None:
        super().__init__(status_code=403, code=code, message=message)


class NotFoundError(AppError):
    def __init__(self, resource: str, resource_id: Any = None) -> None:
        details = {"resource": resource}
        if resource_id is not None:
            details["id"] = str(resource_id)
        super().__init__(
            status_code=404,
            code="NOT_FOUND",
            message=f"{resource} not found.",
            details=details,
        )


class ConflictError(AppError):
    def __init__(
        self,
        *,
        code: str = "CONFLICT",
        message: str,
        details: Any = None,
    ) -> None:
        super().__init__(status_code=409, code=code, message=message, details=details)


class ValidationDomainError(AppError):
    def __init__(
        self,
        *,
        code: str = "VALIDATION_ERROR",
        message: str,
        details: Any = None,
    ) -> None:
        super().__init__(status_code=422, code=code, message=message, details=details)


class RateLimitExceededError(AppError):
    def __init__(self, retry_after: int) -> None:
        super().__init__(
            status_code=429,
            code="RATE_LIMIT_EXCEEDED",
            message="Too many requests. Please retry later.",
            details={"retry_after_seconds": retry_after},
            headers={"Retry-After": str(retry_after)},
        )