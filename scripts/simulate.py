import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import random
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field

import httpx

CITY_CENTER = (28.6139, 77.2090)
MAX_ERRORS_LOGGED = 10


@dataclass
class SimStats:
    orders_created: int = 0
    orders_ready: int = 0
    orders_delivered: int = 0
    orders_failed: int = 0
    offers_accepted: int = 0
    offers_conflicts: int = 0
    batched_assignments: int = 0
    location_pings: int = 0
    sse_events_received: int = 0
    double_assignments: int = 0
    capacity_violations: int = 0
    max_concurrent_orders_per_rider: int = 0
    errors_logged: int = 0
    order_to_rider: dict[str, str] = field(default_factory=dict)
    rider_active_orders: dict[str, set[str]] = field(
        default_factory=lambda: defaultdict(set)
    )


def _log_error(stats: SimStats, message: str) -> None:
    if stats.errors_logged < MAX_ERRORS_LOGGED:
        stats.errors_logged += 1
        print(f"[ERROR] {message}")


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def sign_webhook(payload: dict, secret: str) -> tuple[bytes, dict[str, str]]:
    ts = int(time.time())
    raw = json.dumps(payload, separators=(",", ":")).encode()
    sig = hmac.new(
        secret.encode(),
        f"{ts}.".encode() + raw,
        hashlib.sha256,
    ).hexdigest()
    return raw, {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def _post_status_with_retry(
    client: httpx.AsyncClient,
    order_id: str,
    status: str,
    headers: dict[str, str],
) -> httpx.Response | None:
    for attempt in range(2):
        try:
            return await client.post(
                f"/api/orders/{order_id}/status",
                headers=headers,
                json={"status": status},
            )
        except httpx.HTTPError:
            if attempt == 0:
                await asyncio.sleep(0.3)
    return None


async def complete_order(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    rider_id: str,
    order_id: str,
    stats: SimStats,
) -> None:
    """Drive an accepted order through PICKED_UP -> DELIVERED concurrently."""
    await asyncio.sleep(random.uniform(0.8, 1.5))
    p_resp = await _post_status_with_retry(client, order_id, "PICKED_UP", headers)
    if p_resp is None or p_resp.status_code != 200:
        stats.orders_failed += 1
        detail = p_resp.status_code if p_resp is not None else "network_error"
        _log_error(stats, f"PICKED_UP failed for order {order_id}: {detail}")
        return

    await asyncio.sleep(random.uniform(0.8, 1.5))
    d_resp = await _post_status_with_retry(client, order_id, "DELIVERED", headers)
    if d_resp is None or d_resp.status_code != 200:
        stats.orders_failed += 1
        detail = d_resp.status_code if d_resp is not None else "network_error"
        _log_error(stats, f"DELIVERED failed for order {order_id}: {detail}")
        return

    stats.orders_delivered += 1
    stats.rider_active_orders[rider_id].discard(order_id)


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict,
    stats: SimStats,
    stop_event: asyncio.Event,
) -> None:
    rid = rider["id"]
    capacity = rider["capacity"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    lat = CITY_CENTER[0] + random.uniform(-0.015, 0.015)
    lng = CITY_CENTER[1] + random.uniform(-0.015, 0.015)
    last_ping = 0.0
    in_flight: set[asyncio.Task[None]] = set()

    # Jitter start to avoid all riders polling on the exact same millisecond
    await asyncio.sleep(random.uniform(0.0, 0.4))

    try:
        while not stop_event.is_set():
            in_flight = {t for t in in_flight if not t.done()}
            now = time.monotonic()

            # 5-second location pings (M3)
            if now - last_ping >= 5.0:
                lat = _clamp(lat + random.uniform(-0.001, 0.001), -85.0, 85.0)
                lng = _clamp(lng + random.uniform(-0.001, 0.001), -180.0, 180.0)
                with contextlib.suppress(httpx.HTTPError):
                    resp = await client.post(
                        f"/api/riders/{rid}/location",
                        headers=headers,
                        json={"lat": round(lat, 6), "lng": round(lng, 6)},
                    )
                    if resp.status_code == 200:
                        stats.location_pings += 1
                last_ping = now

            try:
                offers_resp = await client.get(
                    f"/api/riders/{rid}/offers", headers=headers
                )
            except httpx.HTTPError:
                await asyncio.sleep(0.4)
                continue

            if offers_resp.status_code == 200:
                for offer in offers_resp.json().get("offers", []):
                    oid = offer["order_id"]
                    try:
                        acc = await client.post(
                            f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                            headers=headers,
                        )
                    except httpx.HTTPError:
                        continue

                    if acc.status_code == 200:
                        stats.offers_accepted += 1
                        acc_body = acc.json()
                        if acc_body.get("batch_id"):
                            stats.batched_assignments += 1

                        if oid in stats.order_to_rider and stats.order_to_rider[oid] != rid:
                            stats.double_assignments += 1
                        stats.order_to_rider[oid] = rid
                        stats.rider_active_orders[rid].add(oid)

                        local_active = len(stats.rider_active_orders[rid])
                        server_active = int(acc_body.get("active_order_count", local_active))
                        stats.max_concurrent_orders_per_rider = max(
                            stats.max_concurrent_orders_per_rider,
                            local_active,
                            server_active,
                        )
                        if local_active > capacity or server_active > capacity:
                            stats.capacity_violations += 1

                        # Non-blocking so rider keeps polling and can accept up to `capacity`
                        task = asyncio.create_task(
                            complete_order(client, headers, rid, oid, stats)
                        )
                        in_flight.add(task)
                    elif acc.status_code == 409:
                        stats.offers_conflicts += 1
                    else:
                        _log_error(
                            stats,
                            f"accept failed ({acc.status_code}) for offer {offer['offer_id']}",
                        )

            await asyncio.sleep(0.4)
    finally:
        for task in in_flight:
            if not task.done():
                task.cancel()
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)


async def sample_sse_listener(
    client: httpx.AsyncClient,
    order_id: str,
    customer_token: str,
    stats: SimStats,
    stop_event: asyncio.Event,
    read_timeout: float,
) -> None:
    headers = {"Authorization": f"Bearer {customer_token}"}
    stream_timeout = httpx.Timeout(
        connect=10.0, read=max(60.0, read_timeout), write=10.0, pool=10.0
    )
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers=headers,
            timeout=stream_timeout,
        ) as resp:
            if resp.status_code != 200:
                _log_error(stats, f"SSE stream failed ({resp.status_code}) for order {order_id}")
                return
            async for line in resp.aiter_lines():
                if stop_event.is_set():
                    break
                if line.startswith("data:"):
                    stats.sse_events_received += 1
                    if '"DELIVERED"' in line or '"CANCELLED"' in line:
                        break
    except httpx.HTTPError:
        return


async def place_and_ready_order(
    client: httpx.AsyncClient,
    customer: dict,
    restaurant: dict,
    webhook_secret: str,
    stats: SimStats,
) -> str | None:
    total = round(random.uniform(120.0, 650.0), 2)
    try:
        create_resp = await client.post(
            "/api/orders",
            headers={
                "Authorization": f"Bearer {customer['token']}",
                "Idempotency-Key": str(uuid.uuid4()),
            },
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": "Combo Meal", "qty": 1}],
                "total": total,
                "dropoff_lat": round(CITY_CENTER[0] + random.uniform(-0.02, 0.02), 6),
                "dropoff_lng": round(CITY_CENTER[1] + random.uniform(-0.02, 0.02), 6),
            },
        )
    except httpx.HTTPError as exc:
        stats.orders_failed += 1
        _log_error(stats, f"create order network error: {exc}")
        return None

    if create_resp.status_code != 201:
        stats.orders_failed += 1
        _log_error(
            stats,
            f"create order failed ({create_resp.status_code}): {create_resp.text[:120]}",
        )
        return None

    stats.orders_created += 1
    order_id = create_resp.json()["id"]

    # Pay via signed webhook (M6)
    raw, sig_headers = sign_webhook(
        {
            "id": f"sim_evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": total},
        },
        webhook_secret,
    )
    try:
        pay_resp = await client.post(
            "/api/payments/webhook", content=raw, headers=sig_headers
        )
    except httpx.HTTPError as exc:
        stats.orders_failed += 1
        _log_error(stats, f"webhook network error for order {order_id}: {exc}")
        return None

    if pay_resp.status_code != 200:
        stats.orders_failed += 1
        _log_error(
            stats,
            f"webhook failed ({pay_resp.status_code}) for order {order_id}: {pay_resp.text[:120]}",
        )
        return None

    r_headers = {"Authorization": f"Bearer {restaurant['token']}"}
    a_resp = await _post_status_with_retry(client, order_id, "ACCEPTED", r_headers)
    if a_resp is None or a_resp.status_code != 200:
        stats.orders_failed += 1
        detail = a_resp.status_code if a_resp is not None else "network_error"
        _log_error(stats, f"ACCEPTED failed for order {order_id}: {detail}")
        return None

    rd_resp = await _post_status_with_retry(client, order_id, "READY", r_headers)
    if rd_resp is None or rd_resp.status_code != 200:
        stats.orders_failed += 1
        detail = rd_resp.status_code if rd_resp is not None else "network_error"
        _log_error(stats, f"READY failed for order {order_id}: {detail}")
        return None

    stats.orders_ready += 1
    return order_id


async def run_simulation(
    *,
    base_url: str,
    num_orders: int,
    num_riders: int,
    num_restaurants: int,
    rider_capacity: int,
    webhook_secret: str,
    timeout_seconds: int,
) -> None:
    if num_orders < 1 or num_riders < 1 or num_restaurants < 1 or rider_capacity < 1:
        raise ValueError("orders, riders, restaurants, and capacity must all be >= 1.")

    started = time.monotonic()
    stats = SimStats()
    stop_event = asyncio.Event()
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)

    async with httpx.AsyncClient(
        base_url=base_url, limits=limits, timeout=20.0
    ) as client:
        print(
            f"Seeding {num_riders} riders, {num_restaurants} restaurants, {num_orders} customers..."
        )
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_orders,
                "near": {"lat": CITY_CENTER[0], "lng": CITY_CENTER[1]},
                "rider_capacity": rider_capacity,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()

        rider_tasks = [
            asyncio.create_task(rider_loop(client, rider, stats, stop_event))
            for rider in actors["riders"]
        ]
        sse_tasks: list[asyncio.Task[None]] = []

        # Ramp orders in concurrent batches of 20
        sem = asyncio.Semaphore(20)

        async def _guarded_order(idx: int) -> None:
            async with sem:
                cust = actors["customers"][idx]
                rest = actors["restaurants"][idx % len(actors["restaurants"])]
                oid = await place_and_ready_order(
                    client, cust, rest, webhook_secret, stats
                )
                if oid and idx < 10:
                    sse_tasks.append(
                        asyncio.create_task(
                            sample_sse_listener(
                                client,
                                oid,
                                cust["token"],
                                stats,
                                stop_event,
                                float(timeout_seconds),
                            )
                        )
                    )

        await asyncio.gather(*[_guarded_order(i) for i in range(num_orders)])
        print(
            f"Created: {stats.orders_created}/{num_orders}, "
            f"READY: {stats.orders_ready}/{num_orders}. Waiting for completion..."
        )

        while (
            stats.orders_delivered < stats.orders_created
            and time.monotonic() - started < timeout_seconds
        ):
            await asyncio.sleep(1.0)

        stop_event.set()
        await asyncio.gather(*rider_tasks, *sse_tasks, return_exceptions=True)

    elapsed = round(time.monotonic() - started, 2)
    print("\n--- Ordine Simulation Summary ---")
    print(f"Elapsed:             {elapsed}s")
    print(f"Orders created:      {stats.orders_created}/{num_orders}")
    print(f"Orders ready:        {stats.orders_ready}/{stats.orders_created}")
    print(f"Offers accepted:     {stats.offers_accepted}")
    print(f"Offer conflicts:     {stats.offers_conflicts}")
    print(f"Batched assignments: {stats.batched_assignments}")
    print(f"Orders delivered:    {stats.orders_delivered}/{stats.orders_created}")
    print(f"Orders failed:       {stats.orders_failed}")
    print(f"Max active/rider:    {stats.max_concurrent_orders_per_rider} (cap {rider_capacity})")
    print(f"Location pings:      {stats.location_pings}")
    print(f"SSE events received: {stats.sse_events_received}")
    print(f"Double assignments:  {stats.double_assignments}")
    print(f"Capacity violations: {stats.capacity_violations}")

    assert stats.orders_created == num_orders, (
        f"Expected {num_orders} orders created, got {stats.orders_created}"
    )
    assert stats.orders_ready == stats.orders_created, (
        f"Expected {stats.orders_created} orders READY, got {stats.orders_ready}"
    )
    assert stats.orders_failed == 0, f"Encountered {stats.orders_failed} failed order steps!"
    assert stats.orders_delivered == stats.orders_created, (
        f"Only {stats.orders_delivered}/{stats.orders_created} orders delivered before timeout!"
    )
    assert stats.double_assignments == 0, "Double assignment detected!"
    assert stats.capacity_violations == 0, "Rider capacity violation detected!"
    assert stats.sse_events_received > 0, "Expected at least 1 SSE event received!"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ordine dispatch & movement load simulator"
    )
    parser.add_argument("--base-url", default="http://localhost:3000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=15)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()

    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            num_restaurants=args.restaurants,
            rider_capacity=args.capacity,
            webhook_secret=args.webhook_secret,
            timeout_seconds=args.timeout,
        )
    )


if __name__ == "__main__":
    main()