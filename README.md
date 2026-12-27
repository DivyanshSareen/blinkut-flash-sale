# Blinkut Flash Sale

The core of a quick-commerce flash sale, rebuilt to survive the 8 PM spike without overselling.

**Postgres alone decides who gets stock**: each reserve is one conditional `UPDATE`, so the sale can't oversell. Redis sheds load in front of it. Redpanda carries every change out to the catalog and the workers, through an outbox, so no change is ever published without being saved.

## Live

| What | Where |
|---|---|
| API | https://34-126-211-8.sslip.io |
| Dashboard (public, read-only) | https://34-126-211-8.sslip.io/grafana/d/blinkut |
| AI ops MCP server | `https://34-126-211-8.sslip.io/mcp`, read-only token below |
| Architecture (as built) | [ARCHITECTURE.md](ARCHITECTURE.md) |
| API spec | [docs/openapi.yaml](docs/openapi.yaml) |
| Event schemas | [docs/events.md](docs/events.md) |
| Load test and results | [load/README.md](load/README.md) |
| AI ops demo | [docs/ai-ops-demo.md](docs/ai-ops-demo.md) |
| Original design and build plan | [DESIGN.md](DESIGN.md) |

It runs on one GCP VM (e2-standard-4, Debian 13) with Docker Compose. `EVAL_MODE` is on, and the webhook secret is `whsec_aiopen_r2_test`.

### Try it

```sh
BASE=https://34-126-211-8.sslip.io

# Seed 5 units and 2 users (returns {"users":[{"id","token"}, ...]})
curl -s -X POST $BASE/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"try-1","product_id":"flash-deal","stock":5,"users":2}'
TOKEN=<a token from above>

curl -s $BASE/api/stores/try-1/products
curl -s -X POST $BASE/api/cart/reserve -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"store_id":"try-1","product_id":"flash-deal","qty":1}'
curl -s -X POST $BASE/api/checkout -H "authorization: Bearer $TOKEN" -H "idempotency-key: k1" \
  -H 'content-type: application/json' -d '{"reservation_id":"<reservation_id from above>"}'
curl -s $BASE/api/orders/<order id> -H "authorization: Bearer $TOKEN"   # CONFIRMED within a few seconds
```

### Test logins

There are no fixed accounts or passwords. A buyer's login is a signed JWT (HS256, valid 24 hours), and `POST /api/eval/setup` hands out as many as you ask for, for whichever product it seeds:

```sh
curl -s -X POST https://34-126-211-8.sslip.io/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"demo","product_id":"flash-deal","stock":10,"users":3}'
# {"users":[{"id":"…","token":"eyJ…"}, …]}  ->  send as  Authorization: Bearer <token>
```

| Who | How |
|---|---|
| Buyer | A token from eval setup, as above. Tokens work for any store and product. |
| Dashboard viewer | No login: https://34-126-211-8.sslip.io/grafana/d/blinkut is public and read-only |
| AI ops (MCP) | The read-only token under [AI ops](#ai-ops) |
| Payment provider | Signs webhooks with `whsec_aiopen_r2_test` (see [docs/openapi.yaml](docs/openapi.yaml)) |

Grafana's admin password and the service token between checkout and inventory are not shared.

## Architecture

```mermaid
flowchart TD
  C[Clients and k6] --> G[Caddy gateway: HTTPS, routing, blocks /internal]
  G --> CAT[Catalog: read model]
  G --> INV[Inventory: source of truth]
  G --> CHK[Checkout: saga]
  G --> RS[Restock: bonus]
  CHK -->|/internal + service token: start payment, confirm, release| INV
  CAT --> R[(Redis)]
  INV --> R
  INV --> PG[(Postgres: one schema per service, each with an outbox)]
  CHK --> PG
  PG -->|one relay per schema| RP[Redpanda]
  RP --> CAT
  RP --> N[Notifier]
  RP --> RS
  RP --> PAY[Payment mock]
  PAY -->|signed webhook, through the gateway| G
```

| Service | Owns | Reads |
|---|---|---|
| **inventory** | stock, reservations with a 5-minute TTL, the expiry sweeper, the spike guard, store locations and nearest-store reserve | Postgres (decides), Redis (guard only) |
| **checkout** | orders, the saga, idempotency keys, the payment webhook, a recovery loop | Postgres; calls inventory's `/internal` routes |
| **catalog** | the product list (CQRS read model) | Redis, built from `inventory.events` |
| **notifier** | notifications | `orders.events` |
| **restock** (bonus) | sales per minute, restock suggestions | `orders.events`, `inventory.events` |
| **relay** ×2 | sends each schema's outbox to Redpanda | Postgres |
| **payment mock** | a provider with a delayed, signed (and optionally failing) webhook | `payments.commands` |
| **mcp** | the AI ops tools | Prometheus, Loki |

Each service writes only to its own Postgres schema. Stack: TypeScript on Node 26 with Fastify, Postgres 18, Redis 8, Redpanda, and Caddy 2. Monitoring runs on Prometheus, Loki, Alloy and Grafana.

## Consistency model

- **Stock is strongly consistent, in one place.** A reserve is one SQL statement that does three things together, or none of them:
  - takes the units (`UPDATE stock ... WHERE available >= qty`)
  - inserts the reservation
  - writes `stock.changed` to the outbox

  The row lock makes buyers of one product take turns, and the `WHERE` re-checks stock under the lock. `available + reserved + sold = seeded` is checked constantly and exported as a metric (`blinkut_oversell_units`, `blinkut_ledger_mismatch_products`).
- **Every state change is conditional.** It is an `UPDATE ... WHERE status = <expected>`, so two competing changes can't both win and every step is safe to repeat. One example is confirm against the sweeper's expiry.
- **Everything else is eventually consistent, and says so.** The catalog's stock, notifications and restock numbers follow from events within about a second. They can briefly lag, but they never decide anything: a reserve against a product the catalog still shows as available simply gets 409.
- **No dual writes.** Events go to an outbox table in the same transaction as the change. A relay publishes them in order, with the same `event_id` on a resend. Consumers drop repeats by stock `version` or by `event_id`. Events for one product share a key, so they stay in order.

### Checkout saga

1. Claim the `Idempotency-Key`.
2. Inventory moves the hold to PAYING (180 s).
3. Insert the order and `payment.requested` in one transaction.
4. The provider's signed webhook arrives and is recorded by `event_id`: the order becomes PAID, or it is cancelled.
5. Inventory confirms the hold, and the order becomes CONFIRMED with `order.confirmed`.

**Compensation:**
- **Payment failed, or no webhook within 120 s:** the order is cancelled and the hold released.
- **Paid after the hold expired, or after cancellation:** the payment is refunded and the order is never confirmed.

A recovery loop retries any unfinished step every 2 s. Details and the full failure table are in [DESIGN.md](DESIGN.md#checkout-saga).

## Spike protection

Reserve turns away requests that can't succeed before they reach Postgres:
1. a per-user rate limit (10/s)
2. a sold-out flag in Redis
3. a waiting room for flash products (burst of 1,000, then 200/s), which answers with a queue position
4. a write cap (40 concurrent writes and a short queue)

Each answers 429 with `Retry-After`, or 409 for sold out.

The guard steps that use Redis are skipped if Redis doesn't answer within 100 ms, so a Redis outage slows nothing down. The catalog never calls inventory, so it stays up when inventory is slow. If a service is down, the gateway waits up to 10 s for inventory, then answers 503 with `Retry-After`.

## Nearest store with stock (bonus)

`POST /api/cart/reserve-nearest {product_id, qty, lat, lng}` holds stock at the nearest store that has it, and answers `{reservation_id, store_id, distance_km}`.

1. **Redis finds the stores worth trying.** `GEOSEARCH` returns up to 10 stores within 10 km, nearest first. Store locations live in Postgres (`inventory.store_locations`); Redis keeps a geo index, rebuilt from Postgres when inventory starts. If Redis is down, slow or returns nothing, the same query runs in Postgres (haversine in SQL).
2. **Postgres decides who gets the unit.** Each store is tried with the same one-statement reserve as `/api/cart/reserve`. If two buyers chase the last unit of the nearest store, the loser's statement updates no row, and it moves on to the next store.

So Redis answers "which stores are worth trying" and Postgres answers "did you get it", the same split as the rest of the system. The result is an ordinary reservation, so checkout and the saga are unchanged. A store is placed with `POST /api/eval/store-location {store_id, lat, lng}` (eval mode only, like eval setup).

## Feature status

Everything below is live and covered by tests that pass on the deployment (100 of 100).

| Item | Status | Where |
|---|---|---|
| **M1** contracts and auth | ✅ Done | [docs/openapi.yaml](docs/openapi.yaml), [docs/events.md](docs/events.md). Users have HS256 JWTs. Services use a service token on `/internal`, which Caddy blocks from outside. The webhook is HMAC-signed. |
| **M2** zero oversell | ✅ Done | [services/inventory/src/reserve.ts](services/inventory/src/reserve.ts); race tests in [tests/race.test.ts](tests/race.test.ts) |
| **M3** saga | ✅ Done | [services/checkout/src/](services/checkout/src/); tests in [tests/checkout.contract.test.ts](tests/checkout.contract.test.ts), [tests/checkout.race.test.ts](tests/checkout.race.test.ts) |
| **M4** outbox and consumers | ✅ Done | [services/relay/](services/relay/), [services/shared/consumer.ts](services/shared/consumer.ts), catalog replay; tests in [tests/relay.test.ts](tests/relay.test.ts), [tests/catalog.test.ts](tests/catalog.test.ts) |
| **M5** spike protection | ✅ Done | [services/inventory/src/guard.ts](services/inventory/src/guard.ts); tests in [tests/limits.test.ts](tests/limits.test.ts) |
| **M6** load test | ✅ Done | [load/](load/): script, raw results and report |
| **M7** observability and AI ops | ✅ Done | JSON logs with `correlation_id`, RED metrics, the dashboard, and the MCP server ([services/mcp/](services/mcp/)). Tests in [tests/observability.test.ts](tests/observability.test.ts), [tests/mcp.test.ts](tests/mcp.test.ts). Demo in [docs/ai-ops-demo.md](docs/ai-ops-demo.md). |
| **G1** chaos | ✅ Done | Tests stop a consumer or relay mid-flow and check that it catches up: the catalog (P5), notifier (O5), inventory relay (O4), inventory (C12, C13, M3) and Redis (L6) |
| **G2** dead-letter queue | ✅ Done | After 3 failed tries (or at once, if it isn't JSON) an event goes to `<topic>.dlq` with why it failed, and the consumer moves on. `shared/dlq-replay.ts` sends dead letters back, each once. [services/shared/consumer.ts](services/shared/consumer.ts), [services/shared/dlq-replay.ts](services/shared/dlq-replay.ts); tests in [tests/dlq.test.ts](tests/dlq.test.ts); details in [docs/events.md](docs/events.md#consumers-and-failures) |
| **Bonus** nearest store, restock | ✅ Done | **Nearest store with stock:** `POST /api/cart/reserve-nearest` ([services/inventory/src/nearest.ts](services/inventory/src/nearest.ts)); tests in [tests/nearest.test.ts](tests/nearest.test.ts). **Restock suggestions** from sales velocity: `GET /api/stores/:storeId/restock` ([services/restock/](services/restock/)); tests in [tests/restock.test.ts](tests/restock.test.ts). |
| **Bonus** Kubernetes or Helm | ❌ Not built | One VM with Docker Compose. [ARCHITECTURE.md](ARCHITECTURE.md#scale) covers how it would scale out. |

## Load test

Run with k6 from a separate VM in the same zone, against the live deployment. Full report in [load/README.md](load/README.md).

| Rate | p95 products / reserve / checkout | Errors | Oversell |
|---|---|---|---|
| **500 req/s** | 8.2 / 38.2 / 159.9 ms | 0% | **0** |
| 1,500 req/s offered (1,142 reached) | 5.2 / 5.3 / 9.4 s | 0.03% | **0** |
| 3,000 req/s offered (758 reached) | 16.4 / 18.7 / 21.2 s | 0.92% | **0** |

Up to about 500 req/s on this 4 vCPU VM, every target is met. Past that, the CPU is full: it slows down, but it never oversells and errors stay under 1%.

## AI ops

An MCP server exposes four read-only tools over Prometheus and Loki:

| Tool | Answers |
|---|---|
| `error_summary` | Error counts by service, route and code over a time window, compared with the window before, plus the top warning and error log lines |
| `query_metrics` | Any PromQL query, instant or over a range |
| `search_logs` | Log lines by service, level and text |
| `trace_request` | Every log line for one correlation ID, across services, in order |

Connect any MCP client with this token. It's read-only and sees only what the public dashboard shows, so it is published on purpose:

```sh
claude mcp add --transport http blinkut-ops https://34-126-211-8.sslip.io/mcp \
  --header "Authorization: Bearer mcp_ro_b59bcba42d5abdbd6339bd70ce7cb1f2"
```

Then ask, for example, "why did checkout errors spike at 23:55 IST on 26 Dec?". The recorded answer, checked against what really happened, is in [docs/ai-ops-demo.md](docs/ai-ops-demo.md).

## Run it yourself

You need Docker with Compose.

```sh
cp .env.example .env      # then replace every change-me with a random value (openssl rand -hex 32)
docker compose up -d --build --wait
curl localhost/health     # {"status":"ok"}
```

- To run 2 inventory replicas: `docker compose up -d --scale inventory=2`. Caddy finds them through Docker's DNS.
- Grafana: http://localhost/grafana/

**Tests** (100, run against a running stack):

```sh
cd tests && npm ci
npm run test:local                         # uses ../.env for DATABASE_URL, so it also checks the ledger in Postgres
BASE_URL=https://... npm test              # against another deployment, over HTTP only
```

Some tests stop and start containers to check recovery, so run them against a stack you own.

## Walkthrough questions

**Consistency model.** See [above](#consistency-model). Strong for stock, in one Postgres statement. Eventual for everything that reads it, with versions and `event_id`s making repeats harmless.

**The hardest race we hit.** A deadlock between eval setup and the expiry sweeper:
- Eval setup locks the stock row, then the reservations.
- The sweeper locks a reservation, then the stock row.
- A reserve queued on the same stock row could be the one Postgres cancelled. A concurrency test caught it as a rare 500.

The fix retries the transaction when Postgres reports a deadlock, which is safe because every step is conditional. Each retry is logged.

There was also an earlier design trap, a sweeper that expired many holds in one statement. If two holds shared a product, `UPDATE ... FROM` returned only one hold's units. The sweeper expires one hold at a time with `FOR UPDATE SKIP LOCKED`.

**Why Redpanda.** It speaks the Kafka API, so we get order per key (all events for one product in one partition), replay by offset (the catalog rebuilds from `inventory.events`, which is kept forever) and consumer groups. All of that runs in one container with no ZooKeeper or JVM. A queue like RabbitMQ or SQS would not give us replay.

**What breaks first at 10×.** The CPU of the one VM. At 1,500 req/s Caddy's TLS used about 145% and Postgres about 86%, out of 400%. Checkout slows first, because each sale runs the longest chain in the system. The fixes, in order:
1. Postgres on its own machine
2. TLS and the gateway on their own machine, with more service replicas (Compose already scales them)
3. Monitoring moved off the box

Correctness doesn't change with scale, because Postgres still decides each sale in one statement. Details in [load/README.md](load/README.md#what-breaks-first-and-what-wed-do-at-10).

## AI usage log

This project was built with **Claude Code** (Anthropic's coding agent, in VS Code) as a pair programmer. The design, the decisions and the review were mine; most of the code, tests and docs were written by the agent under those rules.

**How we worked** (rules in [CLAUDE.md](CLAUDE.md)):
- [DESIGN.md](DESIGN.md) was the source of truth. The agent had to ask before departing from it.
- One slice at a time, in the build plan's order. After each slice: what each file does, what could race or fail, and what a judge might ask.
- Tests first, shown failing, then the code until they passed. **No test was changed to make it pass without my approval**, and each such change had to be justified on its merits.
- No number reported that wasn't measured. Heavy test and load runs happened on the GCP VMs, not on my laptop.
- Plain code, and no library added without a reason. Commits were made only when I asked, as small Conventional Commits.

**What the agent did:**
- Wrote the services, SQL, tests, k6 script and docs, slice by slice.
- Ran the test suite and load tests on the VM and reported the real output.
- Debugged the failures those runs found:
  - a Postgres deadlock when eval setup ran while reserves were in flight (now retried)
  - an `increase()` gap in the MCP error counts
  - Caddy's connection churn under load
  - a test reading too much log output
  - a consumer that crashed on a non-JSON message (now sent to the dead-letter queue)
- A sub-agent reviewed the tests for missing edge cases.

**What I decided:**
- The stack and the broker client (Confluent's).
- Which test changes were acceptable.
- Checking the payment amount in the webhook.
- Redis reads for nearest-store, and publishing the read-only MCP token.
- Testing load on the deployed VM rather than a bigger one.
- What to build in the time left.

**Where the agent was wrong, and was corrected:**
- It guessed the VM region from its IP, and got it wrong.
- It claimed a missing index that already existed (the load report was corrected).
- It mislabelled a test (L5 for L6).
- Its first MCP count used `increase()`, which missed errors at the edge of the window. Each was caught by checking against the code or a measurement before it shipped.

**AI in the product:** the MCP server lets any AI client (Claude Code in the demo) investigate incidents from our logs and metrics. See [docs/ai-ops-demo.md](docs/ai-ops-demo.md).
