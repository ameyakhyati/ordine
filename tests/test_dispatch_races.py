import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select, update

from app.database import AsyncSessionLocal
from app.models.dispatch_offer import DispatchOffer, OfferStatus
from app.models.order import Order
from app.models.user import RiderProfile
from tests.conftest import InMemoryQueueHarness, sign_webhook_payload

NEAR = {"lat": 28.6139, "lng": 77.2090}


async def _make_ready_order(
    client: AsyncClient,
    customer_token: str,
    restaurant_id: str,
    restaurant_token: str,
    *,
    dropoff_lat: float = 28.6220,
    dropoff_lng: float = 77.2120,
) -> str:
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {customer_token}"},
            json={
                "restaurant_id": restaurant_id,
                "items": [{"name": "Thali", "qty": 1}],
                "total": 200.0,
                "dropoff_lat": dropoff_lat,
                "dropoff_lng": dropoff_lng,
            },
        )
    ).json()
    raw, sig_headers = sign_webhook_payload(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": 200.0},
        }
    )
    assert (await client.post("/api/payments/webhook", content=raw, headers=sig_headers)).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {restaurant_token}"},
            json={"status": "ACCEPTED"},
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order['id']}/status",
            headers={"Authorization": f"Bearer {restaurant_token}"},
            json={"status": "READY"},
        )
    ).status_code == 200
    return order["id"]


@pytest.mark.asyncio
async def test_parallel_accept_single_winner_and_accurate_capacity(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": NEAR, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    await _make_ready_order(client, cust["token"], rest["id"], rest["token"])
    await queue_harness.run_next_dispatch()

    offers = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    assert len(offers) == 1
    offer_id = offers[0]["offer_id"]

    # Fire 20 concurrent /accept calls at the exact same offer
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for _ in range(20)
        ]
    )
    successes = [r for r in results if r.status_code == 200]
    conflicts = [r for r in results if r.status_code == 409]
    assert len(successes) == 1
    assert len(conflicts) == 19

    async with AsyncSessionLocal() as db:
        rp = (
            await db.execute(select(RiderProfile).where(RiderProfile.user_id == uuid.UUID(rider["id"])))
        ).scalar_one()
        assert rp.active_order_count == 1


@pytest.mark.asyncio
async def test_late_accept_after_30s_rejected_and_cascades_to_next_rider(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": NEAR, "rider_capacity": 1},
        )
    ).json()
    r1, r2 = actors["riders"]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Position Rider 1 closer than Rider 2
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": NEAR["lat"], "lng": NEAR["lng"]},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r2['token']}"},
        json={"lat": NEAR["lat"] + 0.008, "lng": NEAR["lng"] + 0.008},
    )

    order_id = await _make_ready_order(client, cust["token"], rest["id"], rest["token"])
    await queue_harness.run_next_dispatch()

    r1_offers = (
        await client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"]
    assert len(r1_offers) == 1
    offer_id = r1_offers[0]["offer_id"]

    # Simulate second 30.2 (deadline passed before background expire_offer ran)
    async with AsyncSessionLocal() as db:
        await db.execute(
            update(DispatchOffer)
            .where(DispatchOffer.id == uuid.UUID(offer_id))
            .values(expires_at=datetime.now(UTC) - timedelta(seconds=1))
        )
        await db.commit()

    # Rider 1's late accept must fail with 409 OFFER_EXPIRED
    late = await client.post(
        f"/api/riders/{r1['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    assert late.status_code == 409
    assert late.json()["error"]["code"] == "OFFER_EXPIRED"

    # Run cascaded dispatch -> Rider 2 receives the offer and accepts cleanly
    await queue_harness.run_next_dispatch()
    r2_offers = (
        await client.get(
            f"/api/riders/{r2['id']}/offers",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
    ).json()["offers"]
    assert len(r2_offers) == 1 and r2_offers[0]["order_id"] == order_id

    acc = await client.post(
        f"/api/riders/{r2['id']}/offers/{r2_offers[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r2['token']}"},
    )
    assert acc.status_code == 200

    async with AsyncSessionLocal() as db:
        order = (await db.execute(select(Order).where(Order.id == uuid.UUID(order_id)))).scalar_one()
        assert str(order.rider_id) == r2["id"]
        old_offer = (
            await db.execute(select(DispatchOffer).where(DispatchOffer.id == uuid.UUID(offer_id)))
        ).scalar_one()
        assert old_offer.status == OfferStatus.EXPIRED


@pytest.mark.asyncio
async def test_parallel_dispatch_workers_never_double_assign(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 5, "restaurants": 1, "customers": 5, "near": NEAR, "rider_capacity": 1},
        )
    ).json()
    rest = actors["restaurants"][0]
    order_ids = []
    for cust in actors["customers"]:
        oid = await _make_ready_order(client, cust["token"], rest["id"], rest["token"])
        order_ids.append(oid)

    # Fire 3 duplicate parallel dispatch workers per order simultaneously (15 concurrent workers)
    from app.services.dispatch import dispatch_order

    async def _run_one(oid: str) -> None:
        async with AsyncSessionLocal() as db:
            await dispatch_order(db, order_id=uuid.UUID(oid))

    await asyncio.gather(*[_run_one(oid) for oid in order_ids for _ in range(3)])

    # Every rider accepts whatever PENDING offer they received
    accepted_orders: set[str] = set()
    for rider in actors["riders"]:
        offers = (
            await client.get(
                f"/api/riders/{rider['id']}/offers",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
        ).json()["offers"]
        assert len(offers) <= 1  # uq_dispatch_offers_pending_rider enforced
        for offer in offers:
            resp = await client.post(
                f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            assert resp.status_code == 200
            assert offer["order_id"] not in accepted_orders
            accepted_orders.add(offer["order_id"])

    assert len(accepted_orders) == 5