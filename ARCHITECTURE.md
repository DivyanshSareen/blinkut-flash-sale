# Architecture

How the Blinkut flash-sale backend is built, as deployed. The README covers how to run it and where everything is; [DESIGN.md](DESIGN.md) is the original plan.

## The one idea

**Postgres alone decides who gets stock.** Every reserve is one conditional `UPDATE` on the product's stock row. Everything else either protects that statement from load (Redis, the gateway) or spreads its results (Redpanda, the catalog, the workers), and none of it can change stock.

## Overview

```mermaid
flowchart TD
  C[Clients] --> G[Caddy: HTTPS, routing, blocks /internal]
  G --> CAT[catalog]
  G --> INV[inventory]
  G --> CHK[checkout]
  G --> RS[restock]
  G --> MCP[mcp]
  CHK -->|/internal + service token| INV
  INV --> R[(Redis)]
  CAT --> R
  INV --> PG[(Postgres)]
  CHK --> PG
  RS --> PG
  N[notifier] --> PG
  PG -->|outbox| REL[relay x2]
  REL --> RP[Redpanda]
  RP --> CAT
  RP --> N
  RP --> RS
  RP --> PAY[payment mock]
  PAY -->|signed webhook| G
  MCP --> PROM[Prometheus]
  MCP --> LOKI[Loki]
```

Everything runs on one VM with Docker Compose: 18 containers. Inventory, checkout and catalog can run as several replicas (`--scale`); Caddy finds them through Docker's DNS.

## Services and what they own

Each service writes only to its own Postgres schema. Services talk to each other in two ways only: checkout calls inventory's `/internal` HTTP routes, and everything else goes through events.

| Service | Schema and tables | Writes events to | Reads events from |
|---|---|---|---|
| **inventory** | `inventory`: products, stock, reservations, store_locations, outbox | `inventory.events` | – |
| **checkout** | `checkout`: orders, idempotency_keys, webhook_events, outbox | `orders.events`, `payments.commands` | – |
| **catalog** | Redis only: one hash per product | – | `inventory.events` |
| **notifier** | `workers`: processed_events, notifications | – | `orders.events` |
| **restock** | `workers`: sales_by_minute, stock_levels (and processed_events, shared with the notifier) | – | `orders.events`, `inventory.events` |
| **relay** (one per schema) | marks outbox rows sent | Redpanda | – |
| **payment mock** | nothing | signed HTTP webhook | `payments.commands` |
| **mcp** | nothing; reads Prometheus and Loki | – | – |

## Data model

Postgres, one schema per service. No foreign keys cross schemas: checkout knows a reservation only by its id, and asks inventory about it over HTTP.

```mermaid
erDiagram
  PRODUCTS ||--|| STOCK : "store_id, product_id"
  STOCK ||--o{ RESERVATIONS : holds
  RESERVATIONS ||--o| ORDERS : "reservation_id (unique)"
  ORDERS ||--o{ WEBHOOK_EVENTS : receives
  ORDERS ||--o{ IDEMPOTENCY_KEYS : "claimed by"
  PRODUCTS {
    text store_id PK
    text product_id PK
    text name
    int price "paise"
  }
  STOCK {
    text store_id PK
    text product_id PK
    int available
    int reserved
    int sold
    int seeded
    bigint version "only rises"
  }
  RESERVATIONS {
    uuid id PK
    text user_id
    int qty
    text status "HELD PAYING CONFIRMED RELEASED EXPIRED"
    uuid order_id
    timestamptz expires_at
  }
  ORDERS {
    uuid id PK
    text user_id
    uuid reservation_id UK
    int qty
    int amount "paise"
    text status "PENDING_PAYMENT PAID CONFIRMED CANCELLED REFUNDED"
    timestamptz released_at
  }
  IDEMPOTENCY_KEYS {
    text user_id PK
    text key PK
    text request_hash
    uuid order_id
    timestamptz locked_until
    int response_status
    jsonb response_body
  }
  WEBHOOK_EVENTS {
    text event_id PK
    uuid order_id
    text outcome
  }
```

| Schema.table | Key | What it holds, and the rules Postgres enforces |
|---|---|---|
| `inventory.products` | (store_id, product_id) | Name and price (paise, ≥ 0) |
| `inventory.stock` | (store_id, product_id) | `available`, `reserved`, `sold` (each ≥ 0), `seeded`, and `version`, which only rises. `CHECK (available + reserved + sold = seeded)`: Postgres refuses any write that would break the ledger. |
| `inventory.reservations` | id | One hold: user, store, product, `qty > 0`, `status` (one of 5), the `order_id` once paying, `expires_at`. Partial index on open holds by expiry, for the sweeper. |
| `inventory.store_locations` | store_id | `lat` (−90..90), `lng` (−180..180), for nearest-store reserve |
| `inventory.outbox`, `checkout.outbox` | id (bigserial) | Events waiting for the relay: `event_id` (unique), topic, key, type, version, `correlation_id`, `data` (jsonb), `sent_at` |
| `checkout.orders` | id | One order: `reservation_id` **unique** (one order per reservation, whatever the key), `amount` (paise), `status` (one of 5), `cancel_reason`, `released_at`. Partial indexes for the recovery loop. |
| `checkout.idempotency_keys` | (user_id, key) | The request hash, the order id chosen at claim time, a lock, and the stored response |
| `checkout.webhook_events` | event_id | Every webhook ever applied, so a repeat does nothing |
| `workers.processed_events` | (consumer, event_id) | Events a consumer has handled (notifier, restock-orders) |
| `workers.notifications` | id; `event_id` unique | What would be sent to the buyer |
| `workers.sales_by_minute` | (store_id, product_id, minute) | Units sold per minute, for restock |
| `workers.stock_levels` | (store_id, product_id) | Latest `available` and its `version`, for restock |

**Redis** holds no truth, only copies and counters that can be lost:

| Key | Owner | Holds |
|---|---|---|
| `catalog:store:<store>` | catalog | The set of product ids in a store |
| `catalog:product:<store>:<product>` | catalog | name, price, available, and the versions they came from |
| `rl:<user>` | inventory | Rate-limit token bucket (expires in 2 s) |
| `soldout:<store>:<product>` | inventory | Sold-out flag (1 s) |
| `wr:<store>:<product>`, `…:tickets` | inventory | Waiting room: tickets issued, "now serving" |
| `stores:geo` | inventory | Geo index of store locations, rebuilt from Postgres at start |

## Reserve: where stock is decided

`POST /api/cart/reserve` runs these checks, cheapest first. Only the last one touches Postgres.

| Step | Where | Refuses with |
|---|---|---|
| 1. Token and input | process | 401, 400 |
| 2. Rate limit: 10 a second per user (token bucket) | Redis (Lua) | 429 `rate_limited` |
| 3. Sold-out flag, set for 1 s when the last unit goes | Redis | 409 `sold_out` |
| 4. Waiting room per product: burst 1,000, then 200 a second | Redis (Lua) | 429 `waiting_room` + queue position |
| 5. Write cap: 40 reserves in Postgres at once, a short queue | process | 429 `busy` |
| 6. **The statement** | Postgres | 409 `sold_out` |

The statement ([reserve.ts](services/inventory/src/reserve.ts)) does three things in one SQL statement: `UPDATE stock SET available = available - qty ... WHERE available >= qty`, insert the reservation (HELD, 5 minutes), and write `stock.changed` to the outbox. The row lock makes buyers of one product take turns, and the `WHERE` re-checks stock under the lock, at Postgres's default READ COMMITTED.

The rule `available + reserved + sold = seeded` is a `CHECK` constraint on the stock row, so Postgres itself refuses any write that would break it.

Steps 2–4 are skipped if Redis doesn't answer in 100 ms. Redis can only say "not now" or "sold out" early; it never says yes, so losing it costs protection, not correctness.

### Reservation states

| From | To | When | Stock |
|---|---|---|---|
| – | HELD | reserve | available → reserved |
| HELD | PAYING | checkout starts payment; hold extended to 180 s | – |
| PAYING | CONFIRMED | payment succeeded | reserved → sold |
| PAYING | RELEASED | payment failed or timed out | reserved → available |
| HELD or PAYING | EXPIRED | the sweeper finds it overdue | reserved → available |

Every change is `UPDATE ... WHERE status = <expected>`, so two competing changes (say, confirm and expiry) can't both win, and each is safe to repeat. The sweeper expires one hold at a time, `FOR UPDATE SKIP LOCKED`, so several inventory replicas never fight over the same hold.

### Nearest store with stock (bonus)

`POST /api/cart/reserve-nearest` adds one step in front: Redis's geo index (`GEOSEARCH`) lists stores within 10 km, nearest first, falling back to the same query in Postgres. Then it tries the same statement at each store in turn. The answer about *where* comes from Redis; the answer about *whether* still comes from Postgres.

## Checkout saga

Checkout orchestrates each order to `CONFIRMED`, `CANCELLED` or `REFUNDED` ([checkout.ts](services/checkout/src/checkout.ts), [webhook.ts](services/checkout/src/webhook.ts), [orders.ts](services/checkout/src/orders.ts)).

```mermaid
stateDiagram-v2
  [*] --> PENDING_PAYMENT: checkout (hold now PAYING)
  PENDING_PAYMENT --> PAID: success webhook
  PENDING_PAYMENT --> CANCELLED: failure webhook / no webhook in 120 s
  PAID --> CONFIRMED: inventory confirms the hold
  PAID --> REFUNDED: hold had expired
  CANCELLED --> REFUNDED: success arrives late
```

1. **Claim the Idempotency-Key** for (user, key) with a hash of the request and a 30 s lock.
2. **Inventory moves the hold to PAYING** (500 ms timeout). It returns the price, so the client never sends an amount.
3. **One transaction:** insert the order (`PENDING_PAYMENT`), write `payment.requested` to the outbox, and store the response under the key.
4. **The payment mock** posts a signed webhook after a delay.
5. **One transaction:** record the webhook's `event_id`, so a repeat does nothing, and move the order to `PAID` or `CANCELLED`.
6. **Inventory confirms** (or releases) the hold.
7. **One transaction:** `CONFIRMED` plus `order.confirmed` in the outbox.

**Compensation.** A failed or missing payment releases the hold. Money that arrives after the hold expired, or after a cancel, is refunded (`payment.refund_requested`), and the order never becomes `CONFIRMED`.

**Recovery loop** (every 2 s): it retries step 6 for `PAID` orders, cancels orders with no webhook after 120 s, and releases holds of cancelled orders. 120 s is shorter than the 180 s hold, so checkout normally decides before inventory's sweeper does.

**The webhook** is checked by HMAC-SHA256 over the raw bytes, compared in constant time, with a 5-minute window. A success whose amount differs from the order is refused.

## Events

Full schemas: [docs/events.md](docs/events.md).

- **Outbox, no dual writes.** A service inserts the event into its own outbox table in the same transaction as the change. A relay per schema sends unsent rows in id order with an idempotent producer (`acks=all`) and marks them sent only after Redpanda has them on disk. A Postgres advisory lock makes one relay per schema the sender; a second waits as a standby.
- **Order.** Stock and order events are keyed `store:product`, so one product's events share a partition and are read in order.
- **Idempotent consumers.** The catalog and restock keep a value only if its stock `version` is newer. The notifier and restock-orders record `event_id` in `processed_events` in the same transaction as their write.
- **Failures.** A consumer tries an event 3 times. Then it goes to `<topic>.dlq` with the error, and the consumer moves on. A message that isn't JSON goes there at once. `shared/dlq-replay.ts` sends dead letters back, each once.
- **Replay.** `inventory.events` is kept forever, so the catalog can be rebuilt from nothing by reading it from the start.

## Consistency model

| Data | Consistency | Why it's safe |
|---|---|---|
| Stock, reservations | Strong: one Postgres row, one statement | Row lock plus conditional update; `CHECK` constraints as a backstop |
| Orders | Strong per order; the saga moves it step by step | Conditional updates; every step can repeat |
| Catalog stock shown to buyers | Eventual, usually within a second | It never decides: a reserve against a stale "available" just gets 409 |
| Notifications, restock numbers | Eventual | Idempotent consumers; replay rebuilds them |

## When something fails

| Failure | What happens | Tested by |
|---|---|---|
| Redis down | Reserve skips the Redis checks and relies on the write cap and Postgres; the catalog serves its last copy | L6 |
| Inventory down | Catalog keeps serving. Reserve: the gateway waits up to 10 s, then 503 with `Retry-After`. Checkout: 503 `inventory_unavailable`, safe to retry with the same key | C12, C13, M3 |
| Inventory down after payment | The order stays `PAID`; the recovery loop confirms it later, or refunds it if the hold expired meanwhile | X9, X10 |
| Redpanda or a relay down | Reserve and checkout keep working; events wait in the outbox and drain after | O4, E4 |
| A consumer down | Its lag grows, and it catches up from its committed offset | P5, O5 |
| An event that keeps failing | Dead-letter queue, the partition moves on, replay later | D1–D3 |
| Postgres deadlock (eval setup vs sweeper) | The statement is retried; it changed nothing | R6 |
| Load beyond capacity | Requests queue and slow down; 429s shed the excess; no oversell, errors under 1% | [load/](load/) |

## Security

- **Users:** HS256 JWTs signed with `node:crypto`. Only that exact header is accepted, so `alg: none` is refused.
- **Service to service:** a shared service token on `/internal`, compared in constant time. Caddy answers `/internal` with 403 from outside.
- **Webhook:** HMAC signature over the raw body, with a timestamp window.
- **Network:** only ports 22, 80 and 443 are open. Postgres, Redis and Redpanda are on Docker's private network. Secrets live in `.env`, which is not in git.

## Observability

- **Logs:** JSON lines with `correlation_id`, `service`, `level` and `order_id`. One correlation id follows a purchase through checkout, inventory, the outbox, the payment mock, the webhook and the notifier. Alloy ships them to Loki.
- **Metrics:** RED per route (`http_requests_total`, `http_request_duration_seconds`), plus oversell units, ledger mismatches, outbox backlog, consumer lag and dead-letter counts in Prometheus.
- **Dashboard:** public Grafana at `/grafana/`.
- **AI ops:** an MCP server with four read-only tools (`error_summary`, `query_metrics`, `search_logs`, `trace_request`). See [docs/ai-ops-demo.md](docs/ai-ops-demo.md).

## Decisions and trade-offs

| Decision | Why | Trade-off |
|---|---|---|
| Postgres row lock decides stock, not a Redis counter | One source of truth, transactional with the reservation and the event | Buyers of one product take turns on one row. Measured fine here; at far higher load we would split a product's stock across several rows |
| Redpanda | Kafka API: order per key, replay by offset, consumer groups; one container, no JVM or ZooKeeper | One broker, no replication on a single VM |
| Outbox with a polling relay, not CDC | Plain SQL, easy to explain and test | Up to the poll interval of extra delay |
| Orchestrated saga in checkout | One place owns order state and timeouts | Checkout is the coordinator, so the recovery loop is essential |
| Waiting room inside reserve | No extra step for clients or tests | The queue is per product and per store |
| Caddy | Automatic HTTPS, path routing, dynamic upstreams | Its TLS was the biggest CPU user under load |
| One VM | Cheap, and the same Compose file runs locally | It's the limit: about 500 req/s within targets |

## Scale

Measured on the live VM (e2-standard-4) with k6 from another VM ([load/README.md](load/README.md)):
- **At 500 req/s:** every target is met. p95: 8 ms reads, 38 ms reserve, 160 ms checkout; 0 errors.
- **At 3,000 req/s offered:** it reached 758 req/s and slowed down, but there was still no oversell and errors stayed under 1%.

**What breaks first at 10×:** the CPU of the one box. Caddy's TLS goes first, then Postgres. The fixes, in order:
1. Postgres on its own machine
2. TLS at a load balancer
3. More service replicas (Compose already scales them)
4. Monitoring moved off the box

The way stock is decided doesn't change at any scale.
