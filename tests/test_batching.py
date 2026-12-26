import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy import select

from app.database import AsyncSessionLocal
from app.models.order import Order
from tests.conftest import InMemoryQueueHarness
from tests.test_dispatch_races import _make_ready_order

NEAR = {"lat": 28.6139, "lng": 77.2090}


@pytest.mark.asyncio
async def test_same_restaurant_batching_within_detour_cap(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 2, "near": NEAR, "rider_capacity": 2},
        )
    ).json()
    r1, r2 = actors["riders"]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]

    # Place Rider 1 right at restaurant, Rider 2 slightly farther
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": NEAR["lat"], "lng": NEAR["lng"]},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r2['token']}"},
        json={"lat": NEAR["lat"] + 0.01, "lng": NEAR["lng"] + 0.01},
    )

    # Order A -> assigned and accepted by Rider 1 (remains READY, not yet PICKED_UP)
    order_a = await _make_ready_order(
        client, c1["token"], rest["id"], rest["token"], dropoff_lat=28.6220, dropoff_lng=77.2150
    )
    await queue_harness.run_next_dispatch()
    a_offer = (
        await client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"][0]
    acc_a = await client.post(
        f"/api/riders/{r1['id']}/offers/{a_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    assert acc_a.status_code == 200 and acc_a.json()["batch_id"] is None

    # Order B from same restaurant with dropoff ~300m from Order A -> prioritized for Rider 1
    order_b = await _make_ready_order(
        client, c2["token"], rest["id"], rest["token"], dropoff_lat=28.6235, dropoff_lng=77.2165
    )
    await queue_harness.run_next_dispatch()
    b_offers = (
        await client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"]
    assert len(b_offers) == 1 and b_offers[0]["order_id"] == order_b

    acc_b = await client.post(
        f"/api/riders/{r1['id']}/offers/{b_offers[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    assert acc_b.status_code == 200
    batch_id = acc_b.json()["batch_id"]
    assert batch_id is not None
    assert acc_b.json()["active_order_count"] == 2

    # Both Order A and Order B share the exact same batch_id in Postgres
    async with AsyncSessionLocal() as db:
        oa = (await db.execute(select(Order).where(Order.id == uuid.UUID(order_a)))).scalar_one()
        ob = (await db.execute(select(Order).where(Order.id == uuid.UUID(order_b)))).scalar_one()
        assert str(oa.batch_id) == batch_id
        assert str(ob.batch_id) == batch_id