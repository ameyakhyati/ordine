import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update

from app.config import get_settings
from app.database import AsyncSessionLocal
from app.main import create_app
from app.models.dispatch_offer import DispatchOffer, OfferStatus
from app.models.order import Order
from app.models.user import RiderProfile
from tests.conftest import InMemoryQueueHarness, sign_webhook_payload
from tests.test_dispatch_races import _make_ready_order

NEAR = {"lat": 28.6139, "lng": 77.2090}


@pytest.mark.asyncio
async def test_m1_docs_auth_flow_and_eval_flag_gating(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # OpenAPI docs must be served at /docs and schema at /openapi.json
    assert (await client.get("/docs")).status_code == 200
    openapi = (await client.get("/openapi.json")).json()
    assert "/api/orders" in openapi["paths"]
    assert "/api/payments/webhook" in openapi["paths"]
    assert "/api/support/ask" in openapi["paths"]

    # Register & login round-trip for customer and restaurant
    reg = await client.post(
        "/api/auth/register",
        json={
            "name": "Spice Kitchen",
            "email": "Kitchen@Ordine.Test",
            "password": "password123",
            "role": "restaurant",
            "lat": NEAR["lat"],
            "lng": NEAR["lng"],
        },
    )
    assert reg.status_code == 201
    assert reg.json()["user"]["email"] == "kitchen@ordine.test"

    login = await client.post(
        "/api/auth/login",
        json={"email": "kitchen@ordine.test", "password": "password123"},
    )
    assert login.status_code == 200
    assert login.json()["token_type"] == "bearer"

    # When ENABLE_EVAL_HOOKS=false, /api/eval/actors must not be mounted (404 unified envelope)
    monkeypatch.setenv("ENABLE_EVAL_HOOKS", "false")
    get_settings.cache_clear()
    gated_app = create_app()
    async with AsyncClient(
        transport=ASGITransport(app=gated_app), base_url="http://test"
    ) as gated_client:
        hidden = await gated_client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": NEAR},
        )
        assert hidden.status_code == 404
        assert hidden.json()["error"]["code"] == "NOT_FOUND"


@pytest.mark.asyncio
async def test_m2_full_lifecycle_and_cancel_releases_rider_capacity(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
    admin_token: str,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 2, "near": NEAR, "rider_capacity": 2},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]

    # Order 1: Full happy path PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
    o1 = await _make_ready_order(client, c1["token"], rest["id"], rest["token"])
    await queue_harness.run_next_dispatch()
    offer1 = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"][0]
    assert (
        await client.post(
            f"/api/riders/{rider['id']}/offers/{offer1['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).status_code == 200

    # Customer cannot trigger PICKED_UP (403)
    assert (
        await client.post(
            f"/api/orders/{o1}/status",
            headers={"Authorization": f"Bearer {c1['token']}"},
            json={"status": "PICKED_UP"},
        )
    ).status_code == 403

    assert (
        await client.post(
            f"/api/orders/{o1}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "PICKED_UP"},
        )
    ).status_code == 200

    # Rider cannot cancel an order directly (403)
    assert (
        await client.post(
            f"/api/orders/{o1}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "CANCELLED"},
        )
    ).status_code == 403

    delivered = await client.post(
        f"/api/orders/{o1}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert delivered.status_code == 200 and delivered.json()["status"] == "DELIVERED"

    # Cannot transition out of DELIVERED (409)
    assert (
        await client.post(
            f"/api/orders/{o1}/status",
            headers={"Authorization": f"Bearer {admin_token}"},
            json={"status": "CANCELLED"},
        )
    ).status_code == 409

    # Order 2: Accepted by rider, then cancelled by restaurant -> must decrement active_order_count to 0
    o2 = await _make_ready_order(client, c2["token"], rest["id"], rest["token"])
    await queue_harness.run_next_dispatch()
    offer2 = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"][0]
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer2['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    cancel_resp = await client.post(
        f"/api/orders/{o2}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "CANCELLED", "reason": "Kitchen closed"},
    )
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["cancellation_reason"] == "Kitchen closed"

    async with AsyncSessionLocal() as db:
        rp = (
            await db.execute(select(RiderProfile).where(RiderProfile.user_id == uuid.UUID(rider["id"])))
        ).scalar_one()
        assert rp.active_order_count == 0


@pytest.mark.asyncio
async def test_m3_shift_end_auto_declines_pending_offer_and_blocks_pings(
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

    order_id = await _make_ready_order(client, cust["token"], rest["id"], rest["token"])
    await queue_harness.run_next_dispatch()

    # Rider 1 ends shift while holding PENDING offer -> auto-declines & re-enqueues for Rider 2
    shift = await client.post(
        f"/api/riders/{r1['id']}/shift",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"is_active": False},
    )
    assert shift.status_code == 200
    assert shift.json()["declined_offer_count"] == 1

    # Off-shift location ping rejected with 409 RIDER_OFF_SHIFT
    ping = await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": NEAR["lat"], "lng": NEAR["lng"]},
    )
    assert ping.status_code == 409
    assert ping.json()["error"]["code"] == "RIDER_OFF_SHIFT"

    # Re-dispatched order reaches Rider 2
    await queue_harness.run_next_dispatch()
    r2_offers = (
        await client.get(
            f"/api/riders/{r2['id']}/offers",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
    ).json()["offers"]
    assert len(r2_offers) == 1 and r2_offers[0]["order_id"] == order_id

    async with AsyncSessionLocal() as db:
        declined = (
            await db.execute(
                select(DispatchOffer).where(
                    DispatchOffer.rider_id == uuid.UUID(r1["id"]),
                    DispatchOffer.order_id == uuid.UUID(order_id),
                )
            )
        ).scalar_one()
        assert declined.status == OfferStatus.DECLINED


@pytest.mark.asyncio
async def test_m5_live_sse_stream_receives_moving_eta_and_delivery(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": NEAR, "rider_capacity": 1},
        )
    ).json()
    rider = actors["riders"][0]
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # Dropoff ~4 km north of restaurant so ETA movement is clearly measurable
    order_id = await _make_ready_order(
        client, cust["token"], rest["id"], rest["token"], dropoff_lat=28.6500, dropoff_lng=77.2090
    )
    await queue_harness.run_next_dispatch()
    offer = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"][0]
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )

    received: list[tuple[str, dict]] = []

    async def _drive_rider() -> None:
        await asyncio.sleep(0.25)
        # Ping 1: far from dropoff
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 28.6150, "lng": 77.2090},
        )
        await asyncio.sleep(0.15)
        # Ping 2: much closer to dropoff -> ETA must decrease
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 28.6450, "lng": 77.2090},
        )
        await asyncio.sleep(0.15)
        # Deliver -> closes SSE stream cleanly
        await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "DELIVERED"},
        )

    driver_task = asyncio.create_task(_drive_rider())
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {cust['token']}"},
            timeout=10.0,
        ) as resp:
            assert resp.status_code == 200
            assert "text/event-stream" in resp.headers["content-type"]
            current_event = "message"
            async for line in resp.aiter_lines():
                if line.startswith("event:"):
                    current_event = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    received.append((current_event, json.loads(line.split(":", 1)[1].strip())))
    finally:
        await driver_task

    event_names = [name for name, _ in received]
    assert event_names[0] == "snapshot"
    location_etas = [data["eta_minutes"] for name, data in received if name == "rider_location"]
    assert len(location_etas) == 2
    assert location_etas[1] < location_etas[0]
    assert any(data.get("status") == "DELIVERED" for _, data in received)


@pytest.mark.asyncio
async def test_m7_delay_classifications_and_no_invented_status(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Ensure deterministic grounded tool path runs even if local .env has no Gemini key
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    get_settings.cache_clear()

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": NEAR},
        )
    ).json()
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    # 1. Non-existent order UUID -> never invents a status
    missing = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": str(uuid.uuid4()), "question": "Where is my order?"},
    )
    assert missing.status_code == 200
    assert missing.json()["order_status"] is None

    # 2. Unpaid order older than 5 min -> payment_pending
    order = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Curry", "qty": 1}],
                "total": 180.0,
                "dropoff_lat": 28.62,
                "dropoff_lng": 77.21,
            },
        )
    ).json()
    oid = uuid.UUID(order["id"])

    async with AsyncSessionLocal() as db:
        await db.execute(
            update(Order)
            .where(Order.id == oid)
            .values(created_at=datetime.now(UTC) - timedelta(minutes=10))
        )
        await db.commit()

    ask_pay = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": order["id"], "question": "Why is it late?"},
    )
    assert ask_pay.json()["delay_reason"] == "payment_pending"

    # 3. Accepted order older than 15 min -> restaurant_prep_delay
    raw, sig_headers = sign_webhook_payload(
        {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 180.0}}
    )
    await client.post("/api/payments/webhook", content=raw, headers=sig_headers)
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    async with AsyncSessionLocal() as db:
        await db.execute(
            update(Order)
            .where(Order.id == oid)
            .values(accepted_at=datetime.now(UTC) - timedelta(minutes=25))
        )
        await db.commit()

    ask_prep = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": order["id"], "question": "Why is my order delayed?"},
    )
    assert ask_prep.json()["delay_reason"] == "restaurant_prep_delay"
    assert ask_prep.json()["order_status"] == "ACCEPTED"


@pytest.mark.asyncio
async def test_bonus_rate_limiting_isolated_per_user(
    client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RATE_LIMIT_SUPPORT_PER_MIN", "2")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    get_settings.cache_clear()

    actors = (
        await client.post(
            "/api/eval/actors",
            json={"riders": 0, "restaurants": 0, "customers": 2, "near": NEAR},
        )
    ).json()
    c1, c2 = actors["customers"]

    for _ in range(2):
        ok = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {c1['token']}"},
            json={"question": "Where is my order?"},
        )
        assert ok.status_code == 200

    # 3rd call for Customer 1 hits 429 with Retry-After + consistent error envelope
    limited = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {c1['token']}"},
        json={"question": "Where is my order?"},
    )
    assert limited.status_code == 429
    assert "retry-after" in limited.headers
    assert limited.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"

    # Customer 2 on the exact same client IP is unaffected
    c2_ok = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {c2['token']}"},
        json={"question": "Where is my order?"},
    )
    assert c2_ok.status_code == 200