# Blinkut Flash Sale: system design

Postgres alone decides who gets stock, so the sale cannot oversell. Redis sheds load in front of it, and Redpanda carries changes out to the catalog and workers. Everything runs on one VM with Docker Compose. Submission closes on 27 Dec, 11:59 PM IST.

## Key decisions

| Area | Choice | Reason |
| --- | --- | --- |
| Language | TypeScript with Fastify | Swap it if you know another better: you must explain every line |
| Source of truth | Postgres, one schema per service | Atomic updates and constraints |
| Broker | Redpanda | Kafka API, order per key, replay by offset, one container |
| Cache and limits | Redis | Read model, sold-out check, rate limits, waiting room |
| Saga | Run by checkout | One place holds order state and timeouts |
| Gateway | Caddy | HTTPS and path routing |
| Observability | Prometheus, Grafana, Loki, MCP server | All on the same VM |
| Bonus | Restock suggestions | Reads events only, so it can’t break stock |

## Architecture

```mermaid
flowchart TD
  C[Clients and k6] --> G[Caddy gateway]
  G --> CAT[Catalog and read]
  G --> INV[Inventory]
  G --> CHK[Checkout]
  CHK -->|start payment, confirm, release| INV
  CAT --> R[(Redis)]
  INV --> R
  INV --> PG[(Postgres: state plus outbox)]
  CHK --> PG
  PG -->|outbox relay| RP[Redpanda]
  RP --> CAT
  RP --> RS[Restock worker, bonus]
  RP --> N[Notification worker]
  RP --> PAY[Payment mock]
  PAY -->|signed webhook| G
```

- **Catalog** never calls inventory while serving a request, so it stays up when inventory is slow.
- **Checkout** calls inventory over private HTTP to start payment, confirm or release a reservation.
- **Payment mock** posts its webhook through the public gateway, just as a real provider would.
- Each service writes only to its own Postgres schema.

## Build plan

Build one working slice at a time and deploy each one, because mandatory items count only if they work on the live link.

- [x] **Fri 7 to 9 PM:** public repo, Compose file, tables, Caddy, health checks, first deploy
- [x] **Fri 9 PM to 12 AM:** eval setup, tokens, reserve, expiry sweeper, concurrency test on the live link (M2)
- [x] **Sat 9 AM to 1 PM:** checkout, payment mock, signed webhook, confirm and release, order status (M3)
- [x] **Sat 2 to 5 PM:** outbox relay, catalog, notification worker, replay (M4)
- [x] **Sat 5 to 7 PM:** rate limits, sold-out check, waiting room (M5)
- [x] **Sat 8 to 10 PM:** restock suggestions (bonus, +30)
- [x] **Sun 9 to 11 AM:** logs, metrics, dashboard (M7)
- [x] **Sun 11 AM to 1 PM:** MCP server (M7)
- [x] **Sun 2 to 4 PM:** k6 runs and tuning (M6)
- [x] **Sun 4 to 5 PM:** dead-letter replay and chaos test (G1, G2)
- [x] **Sun 5 to 7 PM:** OpenAPI, event schemas, README (M1)
- [ ] **Sun 7 to 8 PM:** freeze, test every endpoint on the live link, submit

**If you fall behind,** cut in this order: G1 and G2, queue position in the waiting room, then Loki (search container logs instead). Never cut the live concurrency test.

## Inventory: zero oversell

One SQL statement takes the stock, records the reservation and writes the event. Either all three happen or none do. The row lock makes buyers of the same product take turns, and the `WHERE` clause rechecks stock under that lock.

```sql
-- $1 reservation, $2 user, $3 store, $4 product, $5 qty, $6 correlation ID
WITH s AS (
  UPDATE stock
  SET available = available - $5::int, reserved = reserved + $5::int, version = version + 1
  WHERE store_id = $3 AND product_id = $4 AND available >= $5::int
  RETURNING store_id, product_id, available, version
), r AS (
  INSERT INTO reservations (id, user_id, store_id, product_id, qty, status, expires_at)
  SELECT $1, $2, store_id, product_id, $5::int, 'HELD', now() + interval '5 minutes' FROM s
  RETURNING id
), o AS (
  INSERT INTO outbox (topic, key, type, version, correlation_id, data)
  SELECT 'inventory.events', store_id || ':' || product_id, 'stock.changed', version, $6,
         jsonb_build_object('store_id', store_id, 'product_id', product_id,
                            'available', available, 'reason', 'reserved')
  FROM s
)
SELECT r.id, s.available FROM r, s;
```

- No row back means sold out: return 409.
- Accept only a whole-number `qty` from 1 to 10; otherwise return 400. A negative number would add stock.
- Add `CHECK (available >= 0)`, `CHECK (reserved >= 0)` and `CHECK (qty > 0)` as a backstop.
- Keep Postgres on its default isolation level, READ COMMITTED.

**Rule that must always hold:** `available + reserved + sold = seeded stock`.

### Reservation states

| From | To | When | Stock |
| --- | --- | --- | --- |
| HELD | PAYING | Checkout starts; hold extended to 180 s | No change |
| PAYING | CONFIRMED | Payment succeeded | reserved to sold |
| PAYING | RELEASED | Payment failed or timed out | reserved to available |
| HELD or PAYING | EXPIRED | Hold ran out | reserved to available |

Each change updates the row only if it is still in the expected state, so two competing changes can’t both win. Starting payment must also be safe to repeat, in case the first reply was lost:

```sql
-- $1 reservation, $2 order, $3 user
UPDATE reservations
SET status = 'PAYING', order_id = $2, expires_at = now() + interval '180 seconds'
WHERE id = $1 AND user_id = $3
  AND ((status = 'HELD' AND expires_at > now())
    OR (status = 'PAYING' AND order_id = $2))
RETURNING store_id, product_id, qty;
```

Confirm and release follow the same idea: if no row changes but the reservation already has the target status for this order, report success.

**Expiry sweeper.** Every second, expire overdue holds one at a time until none are left, picking each with `ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED`. Don’t expire many in one statement: if two holds share a product, `UPDATE ... FROM` returns stock for only one of them.

## Checkout saga

Checkout drives each order to `CONFIRMED`, `CANCELLED` or `REFUNDED`. Every step can be repeated safely.

1. Save `(user_id, idempotency_key)` with a request hash, a new `order_id` and a 30 s lock.
2. Ask inventory to move the reservation to PAYING, with a 500 ms timeout.
3. In one transaction, insert the order as `PENDING_PAYMENT` and write `payment.requested` to the outbox.
4. The payment mock reads that event and later posts a signed webhook: success, failure or nothing at all.
5. In one transaction, record the webhook’s event ID and mark the order `PAID` or `CANCELLED`. Return 200.
6. Ask inventory to confirm or release.
7. In one transaction, set `CONFIRMED` and write `order.confirmed` to the outbox. Cancelled orders write `order.cancelled` in step 5.

A recovery loop runs every 2 seconds. It retries step 6 for unfinished orders and cancels orders with no webhook after 120 s. That is shorter than the 180 s hold, so checkout normally decides before inventory does.

| Situation | Result |
| --- | --- |
| Same key, same request | Return the stored response |
| Same key, different request | 422 |
| Same key, first request still running | 409; after 30 s a retry resumes with the same `order_id` |
| New key, reservation already has an order | Return that order; `reservation_id` is unique on orders |
| Reservation expired or belongs to someone else | 409, no order |
| Inventory down at checkout | 503, safe to retry with the same key |
| Inventory down after payment | Order stays `PAID`; the loop retries |
| Paid, but the hold has expired | Refund, `REFUNDED` |
| Success webhook after the order was cancelled | Refund, `REFUNDED`; never `CONFIRMED` |
| Webhook sent twice | Ignored by its unique event ID; still 200 |

**Webhook check.** Compute the HMAC over the raw bytes before parsing JSON. Compare in constant time, and reject timestamps more than 5 minutes old with 401.

## APIs, events and data

### Public endpoints

| Endpoint | Service | Access | Responses |
| --- | --- | --- | --- |
| GET /api/stores/:storeId/products | Catalog | Open | 200 |
| POST /api/cart/reserve | Inventory | User token | 201, 400, 409, 429 with Retry-After |
| POST /api/checkout | Checkout | User token, Idempotency-Key | 201, 409, 422, 503 |
| POST /api/payments/webhook | Checkout | X-Signature | 200, 401 |
| GET /api/orders/:id | Checkout | User token, own orders only | 200, 404 |
| POST /api/eval/setup | Inventory | Only when `EVAL_MODE` is on | 200, 404 when off |

- **User tokens** are signed JWTs sent as `Authorization: Bearer`.
- **Internal endpoints** (start payment, confirm, release) live under `/internal`. Caddy blocks that path, and callers need a service token.
- **Eval setup** creates the store and product if missing, cancels old reservations, sets the stock, clears that product’s waiting room and sold-out flag, and writes `product.upserted` and `stock.changed` to the outbox. It raises the stock version and never resets it.

### Events

Every event uses the same envelope:

```json
{"event_id": "uuid", "type": "stock.changed", "schema_version": 1,
 "occurred_at": "2026-12-27T14:30:00Z", "correlation_id": "uuid",
 "key": "store:product", "version": 42, "data": {}}
```

| Event | Topic | Data | Read by |
| --- | --- | --- | --- |
| product.upserted | inventory.events | store_id, product_id, name, price | Catalog |
| stock.changed | inventory.events | store_id, product_id, available, reason | Catalog, restock |
| payment.requested | payments.commands | order_id, amount | Payment mock |
| order.confirmed | orders.events | order_id, user_id, store_id, product_id, qty | Notification, restock |
| order.cancelled | orders.events | order_id, user_id, reason | Notification |

- **No dual writes:** services write events only to their outbox table. One relay per schema sends unsent rows in ID order, waits for the broker to accept them, then marks them sent.
- **Order per product:** `inventory.events` and `orders.events` use `store:product` as the key.
- **Duplicates:** the catalog ignores a stock version it has already seen. Other consumers record `event_id` in `processed_events`.
- **Replay:** keep `inventory.events` forever. To rebuild the catalog, clear its Redis keys and read that topic from the start.
- **Failures:** after 3 tries an event goes to `<topic>.dlq`, and a small command sends it back.

### Tables

| Schema | Tables |
| --- | --- |
| inventory | products, stock, reservations, outbox |
| checkout | orders, idempotency_keys, webhook_events, outbox |
| workers | processed_events, notifications, sales_by_minute |

## Spike protection and caching

Turn away requests that can’t succeed before they reach Postgres. Reserve runs these checks in order:

1. **Token and input:** 401 or 400.
2. **Rate limit:** 10 reserve calls a second per user, then 429. Don’t limit by IP, because the load test comes from one address.
3. **Sold-out flag:** if Redis has `soldout:<store>:<product>`, return 409.
4. **Waiting room:** if it isn’t the user’s turn, 429 with Retry-After and their queue position.
5. **Write cap:** at most 40 database writes at once and a short queue; beyond that, 429 with Retry-After.

**Sold-out flag.** Inventory sets it when a reserve leaves 0 available, with a 1-second lifetime, and deletes it when stock comes back. It holds no stock, so it can’t lose units. At worst, buyers see a false “sold out” for a second.

**Waiting room.** It lives inside the reserve call, so tests need no extra step:

- A user’s first request for a flash product gives them the next ticket number, kept in Redis.
- A “now serving” number rises at a fixed rate, and never gets more than one burst ahead of the last ticket issued.
- A user passes when their ticket is at or below that number.
- Start with a burst of 1,000 and a rate of 200 a second, then tune from load tests.

**Catalog cache.** The catalog’s consumer writes each change straight into Redis, so cached stock is replaced rather than left to expire. Add a 1-second in-process cache on top.

**When something fails**

| Failure | What happens |
| --- | --- |
| Inventory slow or down | Catalog keeps serving; reserve returns 429 or 503 |
| Redis down | Catalog serves its last in-process copy; reserve skips checks 2 to 4 and relies on the write cap |
| Redpanda down | Reserve and checkout still accept requests; events wait in the outbox, so payments and catalog updates are late |

## Observability and AI ops

One correlation ID follows a purchase from the first request through events, the webhook and the notification.

- **Logs:** JSON to standard output with time, service, level, `correlation_id`, `order_id` and error code. Grafana Alloy ships them to Loki.
- **Metrics:** request rate, errors and duration per route. Add oversell count, outbox backlog, consumer lag, and 409 and 429 counts.
- **Oversell count:** units sold and reserved beyond the seeded stock, checked every few seconds. It should stay at 0.
- **Dashboard:** one public, read-only Grafana page.

**MCP server.** It answers “why did checkout errors spike at 20:03?” with four read-only tools:

| Tool | Returns |
| --- | --- |
| error_summary | Error counts by route and code for a time window, against the window before |
| query_metrics | A Prometheus query result |
| search_logs | Matching log lines, filtered by service, code or time |
| trace_request | Every log line for one correlation ID, in order |

Serve it over HTTPS on the live link, with a read-only token in the README. For the demo, stop inventory for a minute, then ask the question and check that the answer cites real log lines.

## Tests and load test

| Test | Pass condition |
| --- | --- |
| 500 users reserve 100 units at once | Exactly 100 succeed, 400 get 409 |
| Same, with a very low write cap and clients that retry on 429 | Exactly 100 succeed |
| Reserve with `qty` 0, -1 and 1.5 | 400, stock unchanged |
| Confirm and expiry race on the same reservations | Each ends in one state; the stock rule holds |
| Same checkout sent 20 times at once | One order, one payment request |
| Checkout killed between steps 2 and 3, then retried | One order, no permanent 409 |
| Webhook sent twice, or with a bad signature | One confirm; 401 |
| Success webhook after cancellation | `REFUNDED`, stock unchanged |
| Checkout of another user’s reservation | 409, no order |
| Catalog consumer killed under load | It catches up; catalog stock matches Postgres |

**k6 on the live link.** Seed products through eval setup, then send 80% catalog reads and 20% reserve and checkout. Run it from another machine, so it doesn’t compete with the services for CPU.

- Report requests per second, p95, error rate and oversell count.
- Targets: oversell 0, 5xx under 1%, p95 under 300 ms.
- Try to pass 3,000 requests a second, where last year’s checkout failed. Report the number you actually reach.
- Count 409 and 429 as expected answers, and show them separately.
- Commit the script and its raw output, plus a smaller version the judges can rerun.

## Deployment

The server is a Google Cloud VM running Debian 13 with Docker. Live at `https://34-126-211-8.sslip.io` (static IP 34.126.211.8), deployed 25 Dec.

- [x] Make the IP static, or the URL can change when the VM restarts
- [x] Open only ports 80, 443 and SSH; keep Postgres, Redis and Redpanda private
- [x] Turn on `EVAL_MODE` and set the webhook secret to `whsec_aiopen_r2_test`
- [ ] Leave the VM running from submission until 31 Jan (FAQ)

## Open questions

Check the contest page or ask the organisers:

- [ ] What JSON fields does their payment webhook send? The design assumes `event_id`, `type`, `order_id` and `amount`.
- [ ] Should the mock payment always succeed during their tests? Until you know, set the live failure rate to 0 and show failures in your own tests.
- [x] When does judging end? The live link must stay up until 31 Jan (FAQ).
