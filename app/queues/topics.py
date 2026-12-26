import logging
import os
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from pydantic import BaseModel
from vercel.queue import Topic, send

from app.config import get_settings

logger = logging.getLogger(__name__)


class DispatchOrderMessage(BaseModel):
    order_id: str
    attempt: int = 0


class ExpireOfferMessage(BaseModel):
    offer_id: str


dispatch_orders_topic = Topic[DispatchOrderMessage]("dispatch-orders")
expire_offers_topic = Topic[ExpireOfferMessage]("expire-offers")

# Optional override hook for pytest / local non-vercel dev runs
TestPublishHook = Callable[[str, BaseModel, int, str | None], Awaitable[None]]
_test_publish_hook: TestPublishHook | None = None


def _has_queue_runtime() -> bool:
    return bool(
        os.environ.get("VERCEL_REGION")
        or os.environ.get("VERCEL_QUEUE_BASE_URL")
        or os.environ.get("VERCEL_DEV_QUEUES_URL")
    )
    
    
def set_test_publish_hook(hook: TestPublishHook | None) -> None:
    global _test_publish_hook
    _test_publish_hook = hook


async def publish_dispatch_order(
    order_id: uuid.UUID,
    *,
    attempt: int = 0,
    delay_seconds: int = 0,
    idempotency_suffix: str | None = None,
) -> None:
    payload = DispatchOrderMessage(order_id=str(order_id), attempt=attempt)
    idem_key = (
        f"dispatch-{order_id}-{attempt}-{idempotency_suffix}"
        if idempotency_suffix
        else None
    )

    if _test_publish_hook is not None:
        await _test_publish_hook("dispatch-orders", payload, delay_seconds, idem_key)
        return
    
    if not _has_queue_runtime():
        logger.debug(
            "Skipping queue send for topic=%s payload=%s (no VERCEL_REGION/queue runtime configured)",
            "dispatch-orders",  # or "expire-offers"
            payload.model_dump(),
        )
        return

    kwargs: dict[str, Any] = {}
    if delay_seconds > 0:
        kwargs["delay"] = timedelta(seconds=delay_seconds)
    if idem_key is not None:
        kwargs["idempotency_key"] = idem_key

    await send(dispatch_orders_topic, payload, **kwargs)


async def publish_expire_offer(
    offer_id: uuid.UUID,
    *,
    delay_seconds: int | None = None,
) -> None:
    settings = get_settings()
    delay = settings.offer_timeout_seconds if delay_seconds is None else delay_seconds
    payload = ExpireOfferMessage(offer_id=str(offer_id))
    idem_key = f"expire-offer-{offer_id}"

    if _test_publish_hook is not None:
        await _test_publish_hook("expire-offers", payload, delay, idem_key)
        return
    
    if not _has_queue_runtime():
        logger.debug(
            "Skipping queue send for topic=%s payload=%s (no VERCEL_REGION/queue runtime configured)",
            "dispatch-orders",  # or "expire-offers"
            payload.model_dump(),
        )
        return

    kwargs: dict[str, Any] = {"idempotency_key": idem_key}
    if delay > 0:
        kwargs["delay"] = timedelta(seconds=delay)

    await send(expire_offers_topic, payload, **kwargs)