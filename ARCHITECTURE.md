# Ordine Architecture

Ordine is a **modular monolith** backend for high-concurrency food delivery order management, asynchronous rider dispatch, 5-second GPS location ingestion, live Server-Sent Events (SSE) tracking, signed payment webhooks, and grounded AI support.

* **Live Production Deployment:** https://ordine.cc
* **Compute & Queue Runtime:** Vercel Functions (FastAPI) + Vercel Queues (`@subscribe` async consumers)
* **Persistent Source of Truth:** PostgreSQL 16 (Neon)
* **Hot-Path Store & Event Bus:** Redis 7 (Upstash)
* **AI Provider:** Google GenAI (`gemini-3.5-flash-lite`)

---

## 1. Codebase Structure

The repository follows a strict layered architecture so HTTP concerns never leak into business logic or queue workers:

```text
HTTP / Queue Trigger  ──▶  Routers / Subscribers  ──▶  Services  ──▶  Models (Postgres) + Redis + Queues
                           (auth, parse, status)       (ACID tx)      (constraints, GEO, Pub/Sub, async jobs)
```

### Folder Tree

```text
ordine/
├── alembic/
│   ├── versions/
│   │   └── 9acbe87cea92_initial_schema.py
│   ├── env.py
│   └── script.py.mako
├── app/
│   ├── auth/
│   │   ├── dependencies.py
│   │   ├── jwt.py
│   │   └── rate_limit.py
│   ├── models/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── dispatch_offer.py
│   │   ├── idempotency_key.py
│   │   ├── order.py
│   │   ├── user.py
│   │   └── webhook_event.py
│   ├── queues/
│   │   ├── dispatch.py
│   │   └── topics.py
│   ├── routers/
│   │   ├── auth.py
│   │   ├── eval.py
│   │   ├── health.py
│   │   ├── orders.py
│   │   ├── payments.py
│   │   ├── riders.py
│   │   └── support.py
│   ├── schemas/
│   │   ├── auth.py
│   │   ├── common.py
│   │   ├── eval.py
│   │   ├── order.py
│   │   ├── payment.py
│   │   ├── rider.py
│   │   └── support.py
│   ├── services/
│   │   ├── actors.py
│   │   ├── dispatch.py
│   │   ├── locations.py
│   │   ├── orders.py
│   │   ├── payments.py
│   │   ├── routing.py
│   │   ├── support.py
│   │   └── tracking.py
│   ├── config.py
│   ├── database.py
│   ├── exceptions.py
│   ├── main.py
│   └── redis_client.py
├── scripts/
│   ├── seed_admin.py
│   └── simulate.py
├── tests/
│   ├── conftest.py
│   ├── test_batching.py
│   ├── test_brief_coverage.py
│   ├── test_dispatch_races.py
│   └── test_orders_and_webhooks.py
├── .env.example
├── alembic.ini
├── ARCHITECTURE.md
├── LICENSE
├── pyproject.toml
├── README.md
└── uv.lock
```

### File-by-File Responsibilities

#### Core Application (`app/`)

| File | Responsibility |
| :--- | :--- |
| `app/main.py` | FastAPI application factory (`create_app`), startup security check (`lifespan`), global exception handlers enforcing one unified `{"error": {"code", "message", "details"}}` JSON envelope, `/docs` OpenAPI setup, and router registration (conditionally mounting `/api/eval` via `ENABLE_EVAL_HOOKS`). |
| `app/config.py` | Pydantic `BaseSettings` reading `.env` / environment variables (DB URLs, Redis URL, JWT, webhook secret, dispatch radii, timeouts, ETA constants, delay thresholds, rate limits) and `validate_security()` which refuses startup with insecure/default `JWT_SECRET`. |
| `app/database.py` | Async SQLAlchemy 2.0 engine and `AsyncSessionLocal` factory. Normalizes `postgres://` / `postgresql://` URLs to `postgresql+asyncpg://`, enables SSL when `sslmode=require`, and sets `statement_cache_size=0` for Neon PgBouncer (`-pooler`) compatibility. |
| `app/redis_client.py` | Canonical Redis key builders (`riders:geo`, `riders:last_seen`, `riders:inactive`, `order:{id}:events`, `rider:{id}:active_orders`, `rl:{scope}:{id}`) and lazy async Redis client lifecycle management. |
| `app/exceptions.py` | Pure domain exception hierarchy (`AppError`, `UnauthorizedError`, `ForbiddenError`, `NotFoundError`, `ConflictError`, `ValidationDomainError`, `RateLimitExceededError`) decoupled from FastAPI HTTP responses. |

#### Authentication & Rate Limiting (`app/auth/`)

| File | Responsibility |
| :--- | :--- |
| `app/auth/jwt.py` | HS256 JWT creation/decoding via PyJWT (`algorithms=["HS256"]` pinned) and Argon2id password hashing via `pwdlib`, including a precomputed `_DUMMY_HASH` to prevent login timing leaks. |
| `app/auth/dependencies.py` | `CurrentUser` dataclass, `get_current_user` Bearer JWT dependency, and `require_roles(*roles)` RBAC dependency factory. |
| `app/auth/rate_limit.py` | Atomic Redis Lua sliding-window rate limiter (`enforce_rate_limit`, `rate_limit_user`). Scoped by authenticated `user_id` (or normalized email for auth routes) and designed to fail open on transient Redis errors. |

#### Database Models (`app/models/`)

| File | Responsibility |
| :--- | :--- |
| `app/models/base.py` | SQLAlchemy `DeclarativeBase` with deterministic `NAMING_CONVENTION` for indexes, primary keys, unique constraints, and foreign keys. |
| `app/models/user.py` | `User` (`customer`, `restaurant`, `rider`, `admin`), `RiderProfile` (1:1 PK/FK with `is_active`, `capacity`, `active_order_count` and capacity `CHECK` constraints), and `RestaurantProfile` (1:1 PK/FK with validated kitchen `lat`/`lng`). |
| `app/models/order.py` | `Order`, `OrderStatus`, `PaymentStatus`, coordinates, `batch_id`, `delay_reason`, full lifecycle timestamps, and `CHECK` constraints enforcing payment before accept and rider presence on pickup/delivery. |
| `app/models/dispatch_offer.py` | `DispatchOffer`, `OfferStatus` (`PENDING`, `ACCEPTED`, `EXPIRED`, `DECLINED`, `CANCELLED`), `expires_at`, and 3 partial unique indexes preventing duplicate active offers or double assignment. |
| `app/models/idempotency_key.py` | `IdempotencyKey` with composite PK `(user_id, key)`, 64-char SHA-256 `request_hash`, cached `status_code` + JSONB `response_body`, and 48-hour `expires_at`. |
| `app/models/webhook_event.py` | `WebhookEvent` storing processed payment webhook `event_id` (PK), `event_type`, `order_id`, and raw JSONB `payload` for atomic deduplication and audit logging. |
| `app/models/__init__.py` | Re-exports all 7 ORM tables onto `Base.metadata` so Alembic autogenerate discovers every schema object. |

#### Pydantic Schemas (`app/schemas/`)

| File | Responsibility |
| :--- | :--- |
| `app/schemas/common.py` | `ErrorBody`, `ErrorResponse`, and `HealthResponse` contracts. |
| `app/schemas/auth.py` | `RegisterRequest` (email normalization + role-specific field validation), `LoginRequest`, `UserPublic`, `AuthResponse`. |
| `app/schemas/eval.py` | Exact automated-test contract for `POST /api/eval/actors` (`NearCoords`, `EvalActorsRequest`, `EvalActorsResponse`). |
| `app/schemas/order.py` | `OrderItemIn` (accepts `price`/`quantity` aliases), `OrderCreate` (accepts nested `dropoff`, computes/verifies `total`), `OrderStatusUpdate` (accepts `reason` alias), and `OrderResponse` (serializes `Decimal` `total` as a JSON number via `JsonDecimal`). |
| `app/schemas/rider.py` | Location ping (`±85°` Redis GEO lat bounds), shift toggle, exact `{"offers": [{"offer_id", "order_id"}]}` response, and accept-offer response. |
| `app/schemas/payment.py` | `PaymentWebhookPayload` and `PaymentWebhookResponse`. |
| `app/schemas/support.py` | `SupportAskRequest` (accepts `question` or `message` alias) and grounded `SupportAskResponse` (`answer`, `order_status`, `delay_reason`, `eta_minutes`, `tools_called`). |

#### HTTP Routers (`app/routers/`)

| File | Responsibility |
| :--- | :--- |
| `app/routers/health.py` | `GET /health` (live Postgres `SELECT 1` + Redis `PING` readiness probe) and `GET /api/internal/dispatch-sweep` (`CRON_SECRET` or `admin` JWT protected sweeper). |
| `app/routers/auth.py` | `POST /api/auth/register`, `POST /api/auth/login` (email-scoped rate limits), and `GET /api/auth/me`. |
| `app/routers/eval.py` | `POST /api/eval/actors` test hook (only mounted when `ENABLE_EVAL_HOOKS=true`). |
| `app/routers/orders.py` | `POST /api/orders` (rate-limited, `Idempotency-Key` header), `GET /api/orders/{order_id}`, `POST /api/orders/{order_id}/status`, and `GET /api/orders/{order_id}/track` (SSE stream supporting Bearer header or `?token=` query param). |
| `app/routers/riders.py` | `POST /api/riders/{rider_id}/location`, `POST /api/riders/{rider_id}/shift`, `GET /api/riders/{rider_id}/offers`, and `POST /api/riders/{rider_id}/offers/{offer_id}/accept`, enforcing rider self-ownership or admin access. |
| `app/routers/payments.py` | `POST /api/payments/webhook` reading exact raw request bytes (`await request.body()`) before JSON parsing, with custom OpenAPI schema documentation. |
| `app/routers/support.py` | `POST /api/support/ask` (rate-limited per user) delegating to the grounded AI support service. |

#### Business Logic Services (`app/services/`)

| File | Responsibility |
| :--- | :--- |
| `app/services/actors.py` | Atomic user + profile creation for standard signup (blocks public `admin` registration) and bulk `/api/eval/actors` seeding (with jittered coordinates and initial Redis GEO/presence seeding). |
| `app/services/orders.py` | Single-transaction insert-first idempotent order creation, server-derived pickup coordinates, ownership-before-status RBAC validation, strict state machine transitions, role-based cancellation cutoffs, capacity release, and waking waiting `READY` orders on delivery/cancellation. |
| `app/services/payments.py` | In-memory constant-time `HMAC-SHA256` signature and `±300s` replay verification, atomic `webhook_events` deduplication, exact `Decimal` amount validation, payment status update, and SSE status publication. |
| `app/services/locations.py` | Zero-Postgres 5-second Redis pipeline ingestion (`GEOADD` + `ZADD` + `HGETALL`), live ETA fan-out to Pub/Sub, `GEOSEARCH` nearest-rider lookup with lazy `>60s` offline pruning, and shift toggling with auto-decline of pending offers. |
| `app/services/routing.py` | Pluggable `RoutingProvider` protocol, Haversine × `1.3` road-circuity distance/time math, status-aware ETA estimation, and 2-order batch added-detour calculation (`min(P->A->B, P->B->A) - max(P->A, P->B)`). |
| `app/services/dispatch.py` | Asynchronous rider matching (5 km → 10 km fallback, same-restaurant batch priority, fair round-robin sweep-2 retry, spike retries), 30s offer expiry cascade, `sweep_stranded_orders`, and fixed-lock-order atomic `accept_offer` with shared `batch_id` stamping. |
| `app/services/tracking.py` | Syncing `rider:{id}:active_orders` Redis cache, fetching fresh rider coordinates, building snapshots, publishing Redis Pub/Sub events, and running the `stream_order_tracking` SSE generator with 15s keepalives and 270s graceful reconnect. |
| `app/services/support.py` | Deterministic ops `delay_reason` classifier from real Postgres timestamps and Gemini tool-calling loop (`get_order_details`, `get_order_timeline`, `get_rider_eta`) with strict anti-hallucination gating and deterministic tool-backed fallback. |

#### Async Queues (`app/queues/`)

| File | Responsibility |
| :--- | :--- |
| `app/queues/topics.py` | Typed Vercel Queue topic definitions (`dispatch-orders`, `expire-offers`), idempotent publish helpers with optional delay, runtime detection, and an injectable test hook (`set_test_publish_hook`) to prevent circular imports. |
| `app/queues/dispatch.py` | `@subscribe` worker entrypoints (`handle_dispatch_order`, `handle_expire_offer`, `max_concurrency=20`) wired via `[[tool.vercel.subscribers]]` in `pyproject.toml`. |

#### Migrations, Scripts, Tests & Config

| File | Responsibility |
| :--- | :--- |
| `alembic/env.py` & `alembic/versions/9acbe87cea92_initial_schema.py` | Async Alembic runner using `DATABASE_URL_DIRECT` (non-pooled Neon URL) and initial migration creating all 7 tables, check constraints, and partial unique indexes. |
| `scripts/seed_admin.py` | Out-of-band CLI script to create or update an `admin` account with an Argon2id password hash. |
| `scripts/simulate.py` | Async load simulator seeding actors via `/api/eval/actors`, driving 100 moving riders (5s GPS pings, concurrent offer acceptance up to `capacity`), 200–300 orders, SSE listeners, and invariant assertions. |
| `tests/conftest.py` | Shared pytest fixtures: real Postgres truncation + Redis flush per test, `InMemoryQueueHarness` for deterministic queue draining, webhook signer, and async ASGI test client. |
| `tests/test_orders_and_webhooks.py` | Auth error envelope, admin signup block, concurrent idempotency (10 parallel requests), webhook HMAC/replay/amount checks, state machine rules, offline rider exclusion, and grounded AI support. |
| `tests/test_dispatch_races.py` | Concurrency race tests: 20 parallel `/accept` calls on one offer, late accept after 30s + cascade to next rider, and 15 parallel dispatch workers across 5 orders. |
| `tests/test_batching.py` | Same-restaurant 2-order route batching within the 1.5 km detour cap and shared `batch_id` verification. |
| `tests/test_brief_coverage.py` | `/docs` schema check, `ENABLE_EVAL_HOOKS=false` gating, full order lifecycle + cancel capacity release, shift-end auto-decline, live SSE moving ETA decrease, delay classification thresholds, and per-user rate limiting. |
| `pyproject.toml` & `uv.lock` | Python 3.12+ dependencies, Ruff lint rules, pytest config, and Vercel app + queue subscriber entrypoints. |

---

## 2. System & Design Architecture

### High-Level Component Diagram

```text
                       ┌────────────────────────────────────┐
                       │  Customers / Restaurants / Riders  │
                       │       Payment Webhook / Ops        │
                       └─────────────────┬──────────────────┘
                                         │ HTTPS REST & SSE
                                         ▼
┌────────────────────────────────────────────────────────────────────────────┐
│                  FastAPI Application (Vercel Functions)                    │
│                                                                            │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────────────┐  │
│  │ Auth &   │ │ Orders & │ │ Riders & │ │ Payments │ │ AI Support (M7)  │  │
│  │ Rate Lim │ │ SSE Track│ │ Location │ │ Webhook  │ │ Gemini Tools     │  │
│  └────┬─────┘ └────┬─────┘ └────┬─────┘ └────┬─────┘ └────────┬─────────┘  │
└───────┼────────────┼────────────┼────────────┼────────────────┼────────────┘
        │            │            │            │                │
        │   ACID tx  │  Pub/Sub   │ Pipeline   │ Raw HMAC       │ Read tools
        │   & locks  │  & cache   │ (Zero DB)  │ + ACID tx      │ + Gemini API
        ▼            ▼            ▼            ▼                ▼
┌─────────────────────┐  ┌──────────────────────────┐  ┌────────────────────┐
│  PostgreSQL (Neon)  │  │     Redis (Upstash)      │  │   Vercel Queues    │
│  7 ACID Tables      │  │  - riders:geo (GEO)      │  │  - dispatch-orders │
│  CHECK + Partial UQ │  │  - riders:last_seen(ZSET)│  │  - expire-offers   │
└──────────▲──────────┘  │  - riders:inactive (SET) │  └─────────┬──────────┘
           │             │  - rider:{id}:active_... │            │ @subscribe
           │             │  - order:{id}:events     │            │ (async)
           │             │  - rl:{scope}:{id} (Lua) │            ▼
           │             └────────────▲─────────────┘  ┌────────────────────┐
           │                          │                │  Dispatch Workers  │
           └──────────────────────────┴────────────────┤ app/queues/        │
             SELECT ... FOR UPDATE + GEOSEARCH         │ dispatch.py        │
                                                       └────────────────────┘
```

### End-to-End Data Flows

#### Flow 1: Order Creation & Signed Payment (M2 + M6)

```text
Customer ──POST /api/orders (Idempotency-Key)──▶ Rate Limiter (Redis Lua)
  ──▶ Validate OrderCreate (resolve total, accept price/quantity/dropoff aliases)
  ──▶ Single Postgres Transaction:
        1. INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING
           • If duplicate: Postgres waits for winner commit, verifies SHA-256 request_hash,
             replays exact cached 201 JSON (or 409 on payload mismatch)
        2. Lookup restaurant_profiles to derive pickup_lat/pickup_lng server-side
        3. INSERT INTO orders (status=PLACED, payment_status=PENDING)
        4. UPDATE idempotency_keys SET response_body = serialized_order
        5. COMMIT ──▶ 201 Created

Mock Provider ──POST /api/payments/webhook (X-Signature)──▶
  1. Read raw request bytes BEFORE JSON parsing
  2. Verify t=<unix> within ±300s and constant-time HMAC-SHA256(secret, "<t>.<raw>")
     (rejects forged/expired traffic with 401 before touching Postgres)
  3. Lock Order row (SELECT ... FOR UPDATE)
  4. INSERT INTO webhook_events ... ON CONFLICT DO NOTHING
     (duplicate event_id returns idempotent 200 {"status": "already_processed"})
  5. Verify data.amount == order.total (422 on mismatch)
  6. Set payment_status=SUCCEEDED, paid_at=now ──▶ COMMIT
  7. Publish SSE `status_update` to Redis channel `order:{id}:events`
```

#### Flow 2: State Transitions, Async Dispatch, 30s Timeout Cascade & Batching (M2 + M4 + Bonus)

```text
Restaurant ──POST /api/orders/{id}/status──▶
  • PLACED -> ACCEPTED: requires payment_status == SUCCEEDED (enforced in code + DB CHECK)
  • ACCEPTED -> READY: commits status=READY, then publishes `DispatchOrderMessage`
    to Vercel Queue `dispatch-orders` (dispatch NEVER runs inside the HTTP request)

Vercel Queue Worker (`handle_dispatch_order` ──▶ `services/dispatch.py:dispatch_order`):
  1. Lazily mark any globally overdue PENDING offers (expires_at <= now) as EXPIRED
  2. Query Redis GEOSEARCH around restaurant pickup (5 km; widens to 10 km if 0 eligible)
     • Pipeline ZSCORE riders:last_seen + SMISMEMBER riders:inactive
     • Filter out and lazily ZREM riders silent >60s or off-shift
  3. Filter candidates in Postgres: is_active=True, active_order_count < capacity,
     and no live unexpired PENDING offer
  4. Rank candidates:
     • Priority 1 (Batching): online riders already holding a READY order at the same
       restaurant whose combined route adds <= 1.5 km detour
     • Priority 2 (Sweep 1): nearest fresh riders never offered this order
     • Priority 3 (Sweep 2): previously EXPIRED riders sorted least-recently-offered first
       (DECLINED riders are never re-offered)
  5. Lock Order row (`FOR UPDATE`), insert DispatchOffer(status=PENDING, expires_at=now+30s)
     inside a nested savepoint (if a concurrent worker grabbed that rider first, catch
     `uq_dispatch_offers_pending_rider` and move cleanly to the next candidate)
  6. COMMIT ──▶ enqueue `ExpireOfferMessage` on `expire-offers` with 30s delay
  7. If 0 riders available: retry up to 10× (3s delay); on exhaustion set
     `delay_reason = 'no_riders_available'` (still woken when riders complete orders)

Rider Acceptance (`POST /api/riders/{id}/offers/{offerId}/accept`):
  1. Acquire row locks in FIXED GLOBAL ORDER:
     Orders (target + optional batch sibling, sorted by UUID) ──▶ RiderProfile ──▶ DispatchOffer
  2. Verify under lock:
     • offer.status == PENDING (else 409)
     • offer.expires_at > now (if late at 30.1s+: mark EXPIRED, commit, re-enqueue dispatch, return 409 OFFER_EXPIRED)
     • order.status == READY and order.rider_id IS NULL (else cancel offer, 409)
     • rider.is_active and rider.active_order_count < rider.capacity (else 409)
  3. Assign order.rider_id, increment rider.active_order_count, mark offer ACCEPTED
     • If eligible same-restaurant READY sibling exists within 1.5 km detour, stamp shared `batch_id`
  4. COMMIT ──▶ sync Redis `rider:{id}:active_orders` hash ──▶ publish SSE `status_update`

Timeout Cascade (`handle_expire_offer` at +30s):
  • Lock offer row (`FOR UPDATE`). If still PENDING and expires_at <= now:
    mark EXPIRED, COMMIT, and publish `dispatch-orders` to cascade to the next nearest rider.
  • If delivered early by the queue, re-enqueue for the remaining seconds.

Delivery / Cancellation Capacity Release:
  • Rider marks PICKED_UP -> DELIVERED (or authorized role marks CANCELLED)
  • Decrements rider.active_order_count under lock, removes order from Redis active-orders hash,
    publishes terminal SSE `status_update`, and wakes up to 2 oldest unassigned READY orders.
```

#### Flow 3: 5-Second Location Ingestion & Live SSE Tracking (M3 + M5)

```text
Rider App (every 5s) ──POST /api/riders/{id}/location──▶
  1. Stateless JWT auth + per-user Redis rate limit (30/min)
  2. Check SISMEMBER riders:inactive (409 RIDER_OFF_SHIFT if off shift)
  3. Single Redis Pipeline (ZERO PostgreSQL queries):
       • GEOADD riders:geo (lng, lat, rider_id)
       • ZADD riders:last_seen {rider_id: now_unix}
       • HGETALL rider:{rider_id}:active_orders
  4. For each active order in the hash:
       • Compute Haversine × 1.3 road-circuity ETA (`services/routing.py`)
       • PUBLISH `rider_location` JSON event to Redis channel `order:{order_id}:events`

Customer ──GET /api/orders/{id}/track (Bearer or ?token=)──▶
  1. Authorize user against Order in a short-lived Postgres session (401/403/404 before 200 stream)
  2. Close DB session
  3. Subscribe to Redis Pub/Sub `order:{order_id}:events` FIRST (prevents lost-event race)
  4. Open short-lived DB session to read current Order + fresh Redis rider coords,
     close DB session, and emit `event: snapshot`
  5. Stream live `status_update` and `rider_location` frames with updating `eta_minutes`
     • Emit `: keepalive` every 15s
     • Emit `event: reconnect` at 270s (before Vercel's 300s function cap)
     • Close cleanly upon `DELIVERED` or `CANCELLED`
```

#### Flow 4: Grounded AI Support & Delay Classification (M7)

```text
User ──POST /api/support/ask──▶ Rate Limiter (15/min per user)
  1. Resolve `order_id` (explicit UUID or caller's most recent order)
  2. Invoke Gemini (`gemini-3.5-flash-lite`) with strict non-hallucination system prompt
     and 3 read-only function tools:
       • `get_order_details`  ──▶ Postgres Order + deterministic `classify_order_delay`
       • `get_order_timeline` ──▶ Postgres stage timestamps + DispatchOffer history
       • `get_rider_eta`      ──▶ Redis live rider coords + Haversine × 1.3 ETA
  3. Every tool call enforces `get_order_for_user` RBAC and persists updated `delay_reason`
     (`payment_pending`, `restaurant_accept_delay`, `restaurant_prep_delay`,
      `no_riders_available`, `rider_pickup_delay`, `rider_transit_delay`, or `on_time`)
  4. Grounding guard: if Gemini emits text with 0 tool calls, errors out, or `GEMINI_API_KEY`
     is unset, discard ungrounded output and return a deterministic summary built directly
     from `get_order_details` + `get_rider_eta` tool outputs.
```

---

## 3. Data Model

### PostgreSQL Tables (Source of Truth)

| Table | Primary Key | Key Columns | Critical Constraints & Indexes |
| :--- | :--- | :--- | :--- |
| `users` | `id` (UUID) | `role`, `name`, `email`, `password_hash` | Unique lowercase `email`, `CHECK (role IN (...))` |
| `rider_profiles` | `user_id` (PK + FK → `users.id`) | `is_active`, `capacity`, `active_order_count` | `CHECK (capacity >= 1)`, `CHECK (active_order_count >= 0 AND active_order_count <= capacity)`, `CHECK (is_active OR active_order_count = 0)` |
| `restaurant_profiles` | `user_id` (PK + FK → `users.id`) | `lat`, `lng` | Valid latitude `[-90, 90]` and longitude `[-180, 180]` |
| `orders` | `id` (UUID) | `customer_id`, `restaurant_id`, `rider_id`, `batch_id`, `status`, `payment_status`, `total`, `items`, coords, `delay_reason`, 8 lifecycle timestamps | `CHECK (status IN ('PLACED','CANCELLED') OR payment_status = 'SUCCEEDED')`, `CHECK (status NOT IN ('PICKED_UP','DELIVERED') OR rider_id IS NOT NULL)`, partial index on `batch_id` |
| `dispatch_offers` | `id` (UUID) | `order_id`, `rider_id`, `status`, `expires_at`, `responded_at` | Partial unique indexes: `uq_dispatch_offers_pending_order`, `uq_dispatch_offers_accepted_order`, `uq_dispatch_offers_pending_rider`; `responded_at` consistency check |
| `idempotency_keys` | `(user_id, key)` | `request_hash`, `status_code`, `response_body`, `expires_at` | `char_length(request_hash) = 64`, `expires_at > created_at`, indexed on `expires_at` |
| `webhook_events` | `event_id` | `event_type`, `order_id`, `payload`, `processed_at` | Atomic deduplication via `ON CONFLICT DO NOTHING` |

### Redis Key Schema (Hot-Path & Realtime)

| Key Pattern | Data Type | Purpose |
| :--- | :--- | :--- |
| `riders:geo` | `GEO` (Sorted Set) | Live rider `(lng, lat)` spatial index for `GEOSEARCH` |
| `riders:last_seen` | `ZSET` | Rider Unix timestamp of last GPS ping (enforces 60s offline cutoff) |
| `riders:inactive` | `SET` | Explicitly off-shift riders (fast rejection of pings without DB queries) |
| `rider:{rider_id}:active_orders` | `HASH` | JSON metadata for orders currently assigned to a rider (enables zero-DB SSE fan-out) |
| `order:{order_id}:events` | `Pub/Sub` | Real-time broadcast channel for `status_update` and `rider_location` SSE events |
| `rl:{scope}:{identifier}` | `ZSET` | Atomic Lua sliding-window timestamps (`PEXPIRE`d to window length) |

---

## 4. Concurrency & Correctness Guarantees

1. **Zero Double Assignment & Deadlock Prevention:** Every transactional write path acquires row locks via `SELECT ... FOR UPDATE` in one fixed global order: **`orders` (sorted ascending by UUID) → `rider_profiles` → `dispatch_offers`**. Even if two parallel workers or two riders contend simultaneously, Postgres serializes them without deadlocks, backed by partial unique indexes (`uq_dispatch_offers_accepted_order`, `uq_dispatch_offers_pending_order`) and `CHECK (active_order_count <= capacity)`.
2. **Database-Enforced 30s Timeout (Late-Accept Safety):** `accept_offer` verifies `offer.expires_at > now` inside the locked transaction rather than trusting background queue timing. A rider clicking accept at second 30.1+ immediately triggers expiry + re-dispatch and receives `409 OFFER_EXPIRED`.
3. **Race-Safe Idempotency:** Both `POST /api/orders` (`idempotency_keys`) and `POST /api/payments/webhook` (`webhook_events`) use single-transaction `INSERT ... ON CONFLICT DO NOTHING`. Concurrent identical requests serialize on the unique index without orphan `IN_PROGRESS` states.
4. **Ownership Checked Before State:** Order mutations verify caller role and ownership (`403`) before checking transition validity (`409`), preventing unauthorized callers from probing an order's current state.

---

## 5. Key Design Trade-Offs

| Decision | Trade-Off & Rationale |
| :--- | :--- |
| **Modular Monolith over Microservices** | Keeps HTTP API, async queue consumers, and ORM models in one repository with shared ACID transactions and zero inter-service network latency, while maintaining strict module boundaries (`routers` / `services` / `queues`). |
| **SSE over WebSockets for Live Tracking** | Order tracking is unidirectional (server → customer). SSE runs over standard HTTP, avoids stateful socket registries across serverless instances, releases Postgres connections before streaming, and cleanly handles Vercel's 300s duration limit via a 270s `reconnect` event. |
| **Redis GEO + Lazy 60s Pruning over PostGIS & Background Sweeps** | Keeping 5-second pings 100% in Redis avoids write amplification on PostgreSQL. Lazy filtering/pruning (`ZSCORE` + `ZREM`) during `GEOSEARCH` guarantees silent riders never receive offers while consuming zero idle Redis commands. |
| **Explicit Shift (`is_active`) Separate from 60s Presence** | Separates intentional off-duty state (Postgres `rider_profiles.is_active`, blocked while carrying orders) from temporary network drops (Redis 60s silence). Ending a shift auto-declines ringing offers and re-dispatches immediately. |
| **1 `PENDING` Offer per Rider (`uq_dispatch_offers_pending_rider`)** | Prevents an unresponsive rider outside a busy hub from hoarding multiple exclusive offers simultaneously. Trade-off: during extreme bursts where all riders hold ringing offers, excess orders briefly enter 3s spike retries (and are woken when riders free capacity). |
| **Haversine × 1.3 Circuity over External Routing APIs** | Provides deterministic, sub-millisecond ETA and batch-detour calculations with zero third-party rate limits or latency spikes. Abstracted behind `RoutingProvider` so OSRM or Google Routes can be swapped in later. |
| **Per-User Fail-Open Rate Limiting** | Keying limits by `user_id` (rather than client IP) prevents 100 simulated riders behind one NAT/IP from tripping false `429`s. Failing open on `RedisError` ensures transient cache outages never block order creation. |
