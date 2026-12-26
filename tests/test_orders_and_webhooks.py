import asyncio
import time
import uuid

import pytest
from httpx import AsyncClient

from app.redis_client import RIDERS_LAST_SEEN_KEY, get_redis
from tests.conftest import InMemoryQueueHarness, sign_webhook_payload

NEAR = {"lat": 28.6139, "lng": 77.2090}


async def _seed_actors(
    client: AsyncClient,
    *,
    riders: int = 2,
    restaurants: int = 1,
    customers: int = 1,
    capacity: int = 2,
) -> dict:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": NEAR,
            "rider_capacity": capacity,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert set(body.keys()) == {"riders", "restaurants", "customers"}
    return body


@pytest.mark.asyncio
async def test_auth_error_envelope_and_admin_signup_blocked(client: AsyncClient) -> None:
    # Public admin self-registration must be blocked with consistent error envelope
    resp = await client.post(
        "/api/auth/register",
        json={
            "name": "Hacker",
            "email": "hacker@ordine.test",
            "password": "supersecretpassword",
            "role": "admin",
        },
    )
    assert resp.status_code == 403
    err = resp.json()
    assert "error" in err
    assert err["error"]["code"] == "FORBIDDEN"

    # Validation error must share the exact same error envelope
    bad = await client.post("/api/orders", json={})
    assert bad.status_code == 401
    assert bad.json()["error"]["code"] == "UNAUTHORIZED"


@pytest.mark.asyncio
async def test_idempotent_order_creation_under_concurrency(client: AsyncClient) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    headers = {
        "Authorization": f"Bearer {customer['token']}",
        "Idempotency-Key": f"idem-{uuid.uuid4()}",
    }
    payload = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Masala Dosa", "qty": 2, "unit_price": "125.00"}],
        "dropoff": {"lat": 28.6200, "lng": 77.2150},
    }

    # Fire 10 simultaneous identical requests with the same Idempotency-Key
    responses = await asyncio.gather(
        *[client.post("/api/orders", json=payload, headers=headers) for _ in range(10)]
    )
    assert all(r.status_code == 201 for r in responses)
    order_ids = {r.json()["id"] for r in responses}
    assert len(order_ids) == 1
    assert responses[0].json()["total"] == 250.0  # JSON number, not string

    # Reusing the same key with a different payload must return 409 Conflict
    different = {**payload, "items": [{"name": "Idli", "qty": 1, "unit_price": "80.00"}]}
    mismatch = await client.post("/api/orders", json=different, headers=headers)
    assert mismatch.status_code == 409
    assert mismatch.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD"


@pytest.mark.asyncio
async def test_webhook_security_and_state_machine_rules(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    create_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Biryani", "qty": 1}],
            "total": 350.0,
            "dropoff_lat": 28.6250,
            "dropoff_lng": 77.2150,
        },
    )
    assert create_resp.status_code == 201
    order_id = create_resp.json()["id"]

    # 1. Unpaid order cannot move PLACED -> ACCEPTED
    unpaid_accept = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid_accept.status_code == 409
    assert unpaid_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # 2. Forged signature rejected (401)
    event = {
        "id": f"evt_{uuid.uuid4().hex}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 350.0},
    }
    bad_body, bad_headers = sign_webhook_payload(event, secret="wrong_secret")
    assert (await client.post("/api/payments/webhook", content=bad_body, headers=bad_headers)).status_code == 401

    # 3. Stale timestamp replay rejected (401)
    old_body, old_headers = sign_webhook_payload(event, timestamp=int(time.time()) - 600)
    assert (await client.post("/api/payments/webhook", content=old_body, headers=old_headers)).status_code == 401

    # 4. Partial-payment mismatch rejected (422)
    underpaid = {**event, "id": f"evt_{uuid.uuid4().hex}", "data": {"order_id": order_id, "amount": 1.0}}
    u_body, u_headers = sign_webhook_payload(underpaid)
    assert (await client.post("/api/payments/webhook", content=u_body, headers=u_headers)).status_code == 422

    # 5. Valid webhook succeeds, duplicate event_id is idempotent 200 OK
    ok_body, ok_headers = sign_webhook_payload(event)
    r1 = await client.post("/api/payments/webhook", content=ok_body, headers=ok_headers)
    r2 = await client.post("/api/payments/webhook", content=ok_body, headers=ok_headers)
    assert r1.status_code == 200 and r1.json()["status"] == "processed"
    assert r2.status_code == 200 and r2.json()["status"] == "already_processed"

    # 6. Legal PLACED -> ACCEPTED -> READY; illegal self-transition & customer late cancel rejected
    acc = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert acc.status_code == 200 and acc.json()["status"] == "ACCEPTED"

    dup_acc = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert dup_acc.status_code == 409

    late_cust_cancel = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={"status": "CANCELLED"},
    )
    assert late_cust_cancel.status_code == 409

    ready = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200 and ready.json()["status"] == "READY"
    assert any(ev.topic == "dispatch-orders" for ev in queue_harness.events)


@pytest.mark.asyncio
async def test_offline_rider_excluded_and_ai_support_grounded(
    client: AsyncClient,
    queue_harness: InMemoryQueueHarness,
) -> None:
    actors = await _seed_actors(client, riders=2, restaurants=1, customers=1)
    r1, r2 = actors["riders"]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]

    # Put Rider 1 right next to restaurant, Rider 2 slightly farther, then make Rider 1 stale (>60s)
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": NEAR["lat"], "lng": NEAR["lng"]},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r2['token']}"},
        json={"lat": NEAR["lat"] + 0.005, "lng": NEAR["lng"] + 0.005},
    )
    redis = get_redis()
    await redis.zadd(RIDERS_LAST_SEEN_KEY, {r1["id"]: time.time() - 90})

    # Place, pay, ACCEPT, READY
    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {customer['token']}"},
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": "Wrap", "qty": 1}],
                "total": 120.0,
                "dropoff_lat": 28.625,
                "dropoff_lng": 77.215,
            },
        )
    ).json()
    raw, sig_headers = sign_webhook_payload(
        {"id": f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 120.0}}
    )
    await client.post("/api/payments/webhook", content=raw, headers=sig_headers)
    await client.post(
        f"/api/orders/{o['id']}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{o['id']}/status",
        headers={"Authorization": f"Bearer {restaurant['token']}"},
        json={"status": "READY"},
    )
    await queue_harness.run_next_dispatch()

    # Stale Rider 1 must receive 0 offers; online Rider 2 must receive the offer
    r1_offers = (
        await client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"]
    r2_offers = (
        await client.get(
            f"/api/riders/{r2['id']}/offers",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
    ).json()["offers"]
    assert len(r1_offers) == 0
    assert len(r2_offers) == 1 and r2_offers[0]["order_id"] == o["id"]

# Grounded AI support must return real status READY and delay_reason without fabricating
    support_resp = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {customer['token']}"},
        json={"order_id": o["id"], "question": "Where is my order?"},
    )
    assert support_resp.status_code == 200
    s_body = support_resp.json()
    assert s_body["order_status"] == "READY"
    assert s_body["delay_reason"] == "on_time"
    assert "ready" in s_body["answer"].lower()
    assert len(s_body["tools_called"]) >= 1