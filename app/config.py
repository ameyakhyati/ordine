import os
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict

_INSECURE_JWT_SECRETS = frozenset(
    {
        "",
        "dev-insecure-secret-change-me-32-bytes",
        "change-me-in-production-use-32-plus-random-bytes",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(".env", ".env.local"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database
    database_url: str = ("postgresql+asyncpg://ordine:ordine_dev_password@127.0.0.1:5432/ordine")
    database_url_direct: str | None = None
    db_pool_size: int = 5
    db_max_overflow: int = 5

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # Auth (M1)
    jwt_secret: str = "dev-insecure-secret-change-me-32-bytes"
    jwt_algorithm: str = "HS256"
    jwt_expiry_minutes: int = 1440  # 24 hours

    # Eval hook, Cron & Idempotency (M2)
    enable_eval_hooks: bool = False
    cron_secret: str | None = None
    idempotency_ttl_hours: int = 48

    # Payments Webhook (M6)
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_tolerance_seconds: int = 300

    # Rider Presence, Dispatch, Routing & Batching (M3, M4, Bonus)
    rider_offline_seconds: int = 60
    offer_timeout_seconds: int = 30
    dispatch_initial_radius_km: float = 5.0
    dispatch_max_radius_km: float = 10.0
    dispatch_spike_retry_delay_seconds: int = 3
    dispatch_max_spike_retries: int = 10
    road_circuity_factor: float = 1.3
    avg_rider_speed_kmh: float = 25.0
    pickup_buffer_minutes: float = 3.0
    batch_max_detour_km: float = 1.5

    # SSE Tracking (M5)
    sse_keepalive_seconds: int = 15
    sse_max_duration_seconds: int = 270  # Close cleanly before Vercel Hobby 300s cap

    # AI Support & Delay Thresholds (M7)
    gemini_api_key: str | None = None
    llm_model: str = "gemini-3.5-flash-lite"
    delay_payment_pending_minutes: int = 5
    delay_restaurant_accept_minutes: int = 5
    delay_restaurant_prep_minutes: int = 15
    delay_no_riders_minutes: int = 3
    delay_rider_pickup_minutes: int = 10
    delay_rider_transit_minutes: int = 25

    # Rate Limiting (Bonus - scoped by user_id)
    rate_limit_enabled: bool = True
    rate_limit_location_per_min: int = 30
    rate_limit_orders_per_min: int = 300
    rate_limit_support_per_min: int = 15
    rate_limit_auth_per_min: int = 20

    @property
    def migrations_database_url(self) -> str:
        return self.database_url_direct or self.database_url

    def validate_security(self) -> None:
        if "PYTEST_CURRENT_TEST" in os.environ:
            return
        secret = self.jwt_secret.strip()
        if secret in _INSECURE_JWT_SECRETS or len(secret) < 32:
            raise RuntimeError(
                "Refusing to start with an insecure or default JWT_SECRET. "
                "Set JWT_SECRET in .env to a random string of at least 32 characters."
            )


@lru_cache
def get_settings() -> Settings:
    return Settings()