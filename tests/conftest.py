import hashlib
import hmac
import json
import time
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Any

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel
from sqlalchemy import text

from app.auth.jwt import create_access_token
from app.config import get_settings
from app.database import AsyncSessionLocal, engine
from app.main import create_app
from app.models.user import User, UserRole
from app.queues.topics import (
    DispatchOrderMessage,
    ExpireOfferMessage,
    set_test_publish_hook,
)
from app.redis_client import close_redis, get_redis
from app.services.dispatch import dispatch_order, expire_offer


@dataclass
class QueuedEvent:
    topic: str
    payload: BaseModel
    delay_seconds: int
    idempotency_key: str | None


class InMemoryQueueHarness:
    """Captures Vercel Queue publishes during pytest and lets tests drain them deterministically."""

    def __init__(self, *, auto_dispatch: bool = False) -> None:
        self.auto_dispatch = auto_dispatch
        self.events: list[QueuedEvent] = []

    async def publish(
        self,
        topic: str,
        payload: BaseModel,
        delay_seconds: int,
        idempotency_key: str | None,
    ) -> None:
        self.events.append(
            QueuedEvent(
                topic=topic,
                payload=payload,
                delay_seconds=delay_seconds,
                idempotency_key=idempotency_key,
            )
        )
        if self.auto_dispatch and topic == "dispatch-orders" and delay_seconds == 0:
            assert isinstance(payload, DispatchOrderMessage)
            async with AsyncSessionLocal() as db:
                await dispatch_order(
                    db,
                    order_id=uuid.UUID(payload.order_id),
                    attempt=payload.attempt,
                )

    async def run_next_dispatch(self) -> None:
        for i, ev in enumerate(self.events):
            if ev.topic == "dispatch-orders":
                self.events.pop(i)
                assert isinstance(ev.payload, DispatchOrderMessage)
                async with AsyncSessionLocal() as db:
                    await dispatch_order(
                        db,
                        order_id=uuid.UUID(ev.payload.order_id),
                        attempt=ev.payload.attempt,
                    )
                return

    async def run_all_expiries(self) -> int:
        ran = 0
        remaining: list[QueuedEvent] = []
        for ev in self.events:
            if ev.topic == "expire-offers":
                assert isinstance(ev.payload, ExpireOfferMessage)
                async with AsyncSessionLocal() as db:
                    await expire_offer(db, offer_id=uuid.UUID(ev.payload.offer_id))
                ran += 1
            else:
                remaining.append(ev)
        self.events = remaining
        return ran


def sign_webhook_payload(
    payload: dict[str, Any],
    *,
    secret: str | None = None,
    timestamp: int | None = None,
) -> tuple[bytes, dict[str, str]]:
    """Sign raw JSON bytes using the exact brief contract: t=<unix>,v1=<hex HMAC-SHA256>."""
    sec = secret if secret is not None else get_settings().payment_webhook_secret
    ts = int(time.time()) if timestamp is None else timestamp
    raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(
        sec.encode("utf-8"),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    headers = {
        "Content-Type": "application/json",
        "X-Signature": f"t={ts},v1={sig}",
    }
    return raw_body, headers


@pytest_asyncio.fixture(autouse=True)
async def clean_state(monkeypatch: pytest.MonkeyPatch) -> AsyncGenerator[None, None]:
    monkeypatch.setenv("ENABLE_EVAL_HOOKS", "true")
    monkeypatch.setenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    get_settings.cache_clear()

    # Reset DB tables & Redis before each test for isolation
    async with AsyncSessionLocal() as db:
        await db.execute(
            text(
                "TRUNCATE TABLE webhook_events, idempotency_keys, dispatch_offers, "
                "orders, rider_profiles, restaurant_profiles, users CASCADE"
            )
        )
        await db.commit()

    redis = get_redis()
    await redis.flushdb()

    yield

    set_test_publish_hook(None)
    # Dispose async pools before function event loop closes (prevents cross-loop errors)
    await close_redis()
    await engine.dispose()
    get_settings.cache_clear()


@pytest.fixture
def queue_harness() -> InMemoryQueueHarness:
    harness = InMemoryQueueHarness(auto_dispatch=False)
    set_test_publish_hook(harness.publish)
    return harness


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest_asyncio.fixture
async def admin_token() -> str:
    async with AsyncSessionLocal() as db:
        admin = User(
            role=UserRole.ADMIN,
            name="Test Admin",
            email="admin@ordine.test",
        )
        db.add(admin)
        await db.commit()
        return create_access_token(admin.id, UserRole.ADMIN)