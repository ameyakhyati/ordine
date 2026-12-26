import uuid

from vercel.queue import subscribe

from app.database import AsyncSessionLocal
from app.queues.topics import (
    DispatchOrderMessage,
    ExpireOfferMessage,
    dispatch_orders_topic,
    expire_offers_topic,
)
from app.services.dispatch import dispatch_order, expire_offer


@subscribe(
    topic=dispatch_orders_topic,
    consumer_group="ordine-dispatch",
    max_concurrency=20,
)
async def handle_dispatch_order(message: DispatchOrderMessage) -> None:
    async with AsyncSessionLocal() as db:
        await dispatch_order(
            db,
            order_id=uuid.UUID(message.order_id),
            attempt=message.attempt,
        )


@subscribe(
    topic=expire_offers_topic,
    consumer_group="ordine-offer-expiry",
    max_concurrency=20,
)
async def handle_expire_offer(message: ExpireOfferMessage) -> None:
    async with AsyncSessionLocal() as db:
        await expire_offer(db, offer_id=uuid.UUID(message.offer_id))