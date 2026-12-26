# Ordine

High-concurrency food delivery order dispatch, 5-second rider location ingestion, live SSE tracking with dynamic ETA, signed payment webhooks, and grounded AI support.

* **Live API:** https://ordine.cc
* **OpenAPI Docs:** https://ordine.cc/docs
* **Health Check:** https://ordine.cc/health
* **Architecture & Trade-Offs:** [ARCHITECTURE.md](./ARCHITECTURE.md)

---

## Tech Stack

* **API Framework:** FastAPI (Python 3.12+, `uv`)
* **Database:** PostgreSQL 16 (Neon) + SQLAlchemy 2.0 Async (`asyncpg`) + Alembic
* **Hot-Path Store & Pub/Sub:** Redis 7 (Upstash) — GEO, sorted sets, Pub/Sub, Lua rate limiting
* **Async Dispatch Queue:** Vercel Queues (`vercel-queue[typed]`, `@subscribe` workers in `app/queues/dispatch.py`)
* **Auth:** PyJWT (`HS256`) + Argon2id (`pwdlib[argon2]`)
* **AI Support:** Google GenAI (`google-genai`, `gemini-3.5-flash-lite`) with real DB/Redis tool calling

---

## Feature Status

| Area | Requirement | Status |
| :--- | :--- | :--- |
| **M1** | JWT auth, 4 roles (`customer`, `restaurant`, `rider`, `admin`), Pydantic validation, unified error format, `/docs` | Implemented |
| **M2** | Order state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` + role cancellation cutoffs), idempotent `POST /api/orders` | Implemented |
| **M3** | Redis GEO + `last_seen` 5s location pings (zero Postgres hits), 60s offline expiry, shift toggle | Implemented |
| **M4** | Async Vercel Queues dispatch on `READY`, 30s offer timeout cascade, deadlock-free `SELECT ... FOR UPDATE` locks, capacity guardrails | Implemented |
| **M5** | Live SSE tracking (`GET /api/orders/:id/track`) via Redis Pub/Sub with dynamic road-circuity ETA | Implemented |
| **M6** | Raw-body `HMAC-SHA256` payment webhook (`X-Signature`), ±300s replay window, idempotent dedup, payment-gated `ACCEPTED` | Implemented |
| **M7** | Grounded tool-calling AI support (`POST /api/support/ask`) + deterministic ops `delay_reason` classification | Implemented |
| **G1** | Concurrency & race integration tests (`tests/test_dispatch_races.py`, 4 test modules) | Implemented |
| **G2** | Load simulator (`scripts/simulate.py`: 200–300 orders, 100 moving riders, SSE verification) | Implemented |
| **Bonus** | Same-restaurant 2-order route batching (`<= 1.5 km` added detour, shared `batch_id`) | Implemented |
| **Bonus** | Per-user Redis Lua sliding-window rate limiting (`429` + `Retry-After`, fail-open) | Implemented |
| **Bonus** | Surge-aware assignment | Not implemented |

---

## Live Load Test Results (`https://ordine.cc`)

Verified against the live Vercel + Neon + Upstash production deployment with 300 orders and 100 moving riders (`capacity=2`):

```text
Elapsed:             110.53s
Orders created:      300/300
Orders ready:        300/300
Offers accepted:     300 (0 conflicts)
Batched assignments: 3
Orders delivered:    300/300 (0 failed)
Max active/rider:    2 (cap 2)
Location pings:      1781
SSE events received: 49
Double assignments:  0
Capacity violations: 0
```

---

## API Reference

All errors across validation (`422`), auth (`401`/`403`), state conflicts (`409`), rate limits (`429`), and server failures (`500`) return one consistent envelope:

```json
{
  "error": {
    "code": "INVALID_STATE_TRANSITION",
    "message": "Cannot transition order from 'PLACED' to 'READY'.",
    "details": {
      "current_status": "PLACED",
      "target_status": "READY"
    }
  }
}
```

### Core & Test-Hook Endpoints

| Method | Path | Auth / Role | Purpose |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Public | Postgres + Redis readiness probe |
| `GET` | `/docs` | Public | Interactive OpenAPI (Swagger) documentation |
| `POST` | `/api/auth/register` | Public | Self-register `customer`, `restaurant`, or `rider` (`admin` blocked with `403`) |
| `POST` | `/api/auth/login` | Public | Email/password login returning JWT `access_token` |
| `GET` | `/api/auth/me` | Any JWT | Inspect current authenticated user ID and role |
| `POST` | `/api/eval/actors` | Env-gated | Bulk-create riders, restaurants, customers + JWTs (`ENABLE_EVAL_HOOKS=true`) |
| `POST` | `/api/orders` | `customer`, `admin` | Create order (supports `Idempotency-Key` header; returns `id`, `status`, numeric `total`) |
| `GET` | `/api/orders/{id}` | Owner / Assigned Rider / Pending-Offer Rider / `admin` | Fetch order JSON with live `eta_minutes` |
| `POST` | `/api/orders/{id}/status` | Role-scoped | Advance state machine or cancel according to role cutoffs |
| `GET` | `/api/orders/{id}/track` | Owner / Assigned Rider / `admin` | Live Server-Sent Events (SSE) tracking stream |
| `POST` | `/api/riders/{id}/location` | Own `rider`, `admin` | 5-second GPS ping (Redis pipeline only; pushes live ETA to active SSE streams) |
| `POST` | `/api/riders/{id}/shift` | Own `rider`, `admin` | Start/end shift (`is_active`); blocks shift-end if carrying orders, auto-declines pending offers |
| `GET` | `/api/riders/{id}/offers` | Own `rider`, `admin` | Returns `{"offers": [{"offer_id", "order_id"}]}` for active unexpired offers |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | Own `rider`, `admin` | Atomically accept offer within 30s window |
| `POST` | `/api/payments/webhook` | `X-Signature` HMAC | Verified, idempotent payment event processor (`payment.succeeded`, `payment.failed`) |
| `POST` | `/api/support/ask` | Any JWT | Grounded AI assistant using live order/timeline/ETA tool calls + delay classifier |
| `GET` | `/api/internal/dispatch-sweep` | `CRON_SECRET` or `admin` | Expire overdue offers and re-enqueue unassigned `READY` orders |

---

## Realtime Tracking Channel (SSE)

* **Endpoint:** `GET /api/orders/{order_id}/track`
* **Response Headers:** `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`
* **Authentication:** Pass `Authorization: Bearer <jwt>` (recommended) or `?token=<jwt>` query parameter (for browser `EventSource`).
* **Delivery Guarantee:** The handler authorizes the caller, subscribes to Redis Pub/Sub (`order:{order_id}:events`) **before** reading the initial Postgres snapshot (so concurrent updates cannot be missed), and closes the database session before entering the stream loop.

### Event Types

* `event: snapshot` — Sent immediately on connect with current `status`, `payment_status`, `rider_id`, `batch_id`, `rider_location`, and `eta_minutes`.
* `event: status_update` — Sent on payment confirmation, rider assignment, `PICKED_UP`, `DELIVERED`, or `CANCELLED`.
* `event: rider_location` — Sent on each 5-second rider GPS ping with updated coordinates and recalculated `eta_minutes`.
* `: keepalive` — SSE comment emitted every 15 seconds during idle windows.
* `event: reconnect` — Sent at 270 seconds (ahead of Vercel's 300s function limit) so clients reconnect cleanly. Stream closes automatically on `DELIVERED` or `CANCELLED`.

Example stream output:

```text
event: snapshot
data: {"order_id": "...", "status": "PICKED_UP", "payment_status": "SUCCEEDED", "rider_id": "...", "batch_id": null, "rider_location": {"lat": 28.615, "lng": 77.209}, "eta_minutes": 9.4, "timestamp": "2026-12-26T12:00:00+00:00"}

event: rider_location
data: {"event": "rider_location", "order_id": "...", "status": "PICKED_UP", "rider_id": "...", "rider_location": {"lat": 28.632, "lng": 77.209}, "eta_minutes": 5.1, "timestamp": "2026-12-26T12:00:05+00:00"}
```

---

## Payment Webhook Contract

* **Endpoint:** `POST /api/payments/webhook`
* **Header:** `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>`
* **Deployment Secret:** `whsec_aiopen_r2_test`
* **Body:**
  ```json
  {
    "id": "evt_123456",
    "type": "payment.succeeded",
    "data": {
      "order_id": "00000000-0000-0000-0000-000000000000",
      "amount": 250.0
    }
  }
  ```
* **Verification Rules:**
  * Exact raw request bytes are verified in constant time (`hmac.compare_digest`) before touching PostgreSQL.
  * Forged signatures or timestamps outside `±300s` return `401 Unauthorized`.
  * Duplicate `id` values are deduplicated atomically (`INSERT ... ON CONFLICT DO NOTHING` on `webhook_events`) and return idempotent `200 OK` (`{"status": "already_processed"}`).
  * `data.amount` must match `order.total` (`422` on mismatch).
  * `PLACED -> ACCEPTED` is blocked both in application logic and via Postgres `CHECK` constraint until `payment_status = 'SUCCEEDED'`.

---

## Local Setup

### Prerequisites

* Python `3.12+` and [`uv`](https://docs.astral.sh/uv/)
* PostgreSQL 16 and Redis 7 (local services or Neon + Upstash)
* Vercel CLI (`npm install -g vercel`) to emulate Vercel Queues locally

### 1. Install Dependencies & Configure Environment

```bash
uv sync
cp .env.example .env
```

Edit `.env` with your PostgreSQL URL, Redis URL, a random 32+ character `JWT_SECRET`, and (optionally) `GEMINI_API_KEY`.

### 2. Run Database Migrations

```bash
uv run alembic upgrade head
```

### 3. Start API + Async Dispatch Workers Locally

```bash
vercel dev
```

`vercel dev` starts the FastAPI app and local Vercel Queues `@subscribe` consumers (`app/queues/dispatch.py`) on `http://localhost:3000`.

> **Note:** Running plain `uvicorn app.main:app` serves all HTTP and SSE endpoints, but does not run Vercel Queues consumers. Use `vercel dev` or the live Vercel deployment for end-to-end async dispatch.

---

## Environment Variables (`.env.example`)

| Variable | Description | Default / Example |
| :--- | :--- | :--- |
| `DATABASE_URL` | Async Postgres URL (use Neon `-pooler` URL in production) | `postgresql+asyncpg://...` |
| `DATABASE_URL_DIRECT` | Non-pooled Postgres URL used by `alembic upgrade head` | Falls back to `DATABASE_URL` |
| `REDIS_URL` | Redis or Upstash TLS connection URL (`redis://` or `rediss://`) | `redis://127.0.0.1:6379/0` |
| `JWT_SECRET` | Random signing secret (`>= 32` chars; startup fails if default/weak) | Required in prod |
| `JWT_ALGORITHM` | Pinned JWT algorithm | `HS256` |
| `JWT_EXPIRY_MINUTES` | Access token TTL in minutes | `1440` |
| `ENABLE_EVAL_HOOKS` | Mounts `POST /api/eval/actors` when `true` | `false` (`true` on eval deploy) |
| `CRON_SECRET` | Bearer secret authorizing `GET /api/internal/dispatch-sweep` | Optional |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 secret for `POST /api/payments/webhook` | `whsec_aiopen_r2_test` |
| `WEBHOOK_TOLERANCE_SECONDS` | Allowed timestamp skew for webhook replay protection | `300` |
| `GEMINI_API_KEY` | Google AI Studio key for M7 tool-calling (uses deterministic grounded fallback if omitted) | Optional |
| `LLM_MODEL` | Gemini model ID for AI support | `gemini-3.5-flash-lite` |
| `RATE_LIMIT_ENABLED` | Toggle Redis Lua per-user rate limiter | `true` |

---

## Test Logins & Quick Verification

### Option 1: Instant Actors via Eval Hook (Fastest)

When `ENABLE_EVAL_HOOKS=true`, seed actors and receive ready-to-use JWTs for every role in one request:

```bash
curl -s -X POST "[https://ordine.cc/api/eval/actors](https://ordine.cc/api/eval/actors)" \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": {"lat": 28.6139, "lng": 77.2090},
    "rider_capacity": 2
  }'
```

### Option 2: Standard Registration, Login & Admin Seed

* Register a `customer`, `restaurant`, or `rider` at `POST /api/auth/register` and sign in at `POST /api/auth/login`.
* Public `admin` registration is blocked (`403`). Create or update an admin account using the bootstrap script:

```bash
ADMIN_EMAIL=admin@ordine.example ADMIN_PASSWORD=ChangeMe123! \
  uv run python scripts/seed_admin.py
```

---

## Running Tests & Load Simulator

> **Warning:** `pytest` truncates all database tables and flushes the configured Redis DB before each test for isolation. Always point `.env` to a local/test database before running `pytest`.

```bash
# Lint check
uv run ruff check app tests scripts

# Full test suite (auth, state machine, idempotency, webhooks, dispatch races, batching, SSE, AI support, rate limits)
uv run pytest -v

# 300-order / 100-moving-rider simulation against live deployment
uv run python scripts/simulate.py \
  --base-url [https://ordine.cc](https://ordine.cc) \
  --orders 300 \
  --riders 100 \
  --restaurants 15 \
  --capacity 2 \
  --timeout 120
```

---

## Concurrency & Scaling Walkthrough Notes

* **Preventing double assignment & capacity overflow:** `accept_offer` locks rows via `SELECT ... FOR UPDATE` in one fixed global order (`orders` sorted by UUID -> `rider_profiles` -> `dispatch_offers`), eliminating deadlocks. PostgreSQL enforces hard invariants underneath via partial unique indexes (`uq_dispatch_offers_accepted_order`, `uq_dispatch_offers_pending_order`, `uq_dispatch_offers_pending_rider`) and `CHECK (active_order_count <= capacity)`.
* **Late accept after the 30-second timeout:** Even if the delayed `expire-offers` queue job has not yet executed, `accept_offer` checks `offer.expires_at <= now()` inside the locked transaction, flips the offer to `EXPIRED`, commits, re-enqueues dispatch to the next nearest rider, and returns `409 OFFER_EXPIRED`.
* **Scaling 5-second location pings:** `POST /api/riders/:id/location` validates stateless JWT claims and runs a single Redis pipeline (`GEOADD riders:geo` + `ZADD riders:last_seen` + `HGETALL rider:{id}:active_orders`) followed by Pub/Sub ETA fan-out—making **zero PostgreSQL queries per ping**.

---

## AI Usage Log

* **Tools used:** Gemini (architecture design review, concurrency locking analysis, test scaffolding, and debugging assistance).
* **Scope of assistance:** Evaluated locking order and partial unique index invariants, Vercel Queues integration patterns, Pydantic v2 validation edge cases, and race-condition test coverage.
* **Human verification:** All Alembic migrations, SQLAlchemy constraints, Ruff lint checks, `pytest` concurrency suites, `vercel dev` queue runs, and the live 300-order production simulation on `https://ordine.cc` were executed, inspected, and verified directly against PostgreSQL and Redis.
