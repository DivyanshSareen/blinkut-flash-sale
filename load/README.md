# Load test (M6)

A k6 script that runs a flash sale against the live deployment, and the results of running it.

## What the script does

[flash-sale.js](flash-sale.js) sends two kinds of traffic at a fixed arrival rate:

- **80% browsing:** `GET /api/stores/:storeId/products`.
- **20% buying:** `POST /api/cart/reserve` for one unit, then `POST /api/checkout` with an `Idempotency-Key` if the reserve returned 201. Each buyer is a different seeded user, so the per-user rate limit does not skew the result.

It ramps up to the target rate over `RAMP`, then holds it for `HOLD`.

Answers are counted like this:

- **409 (sold out) and 429 (load shed)** are expected in a flash sale. They are counted separately and are not errors.
- **Errors** are everything else: 5xx, timeouts and network failures.
- **Oversell seen by k6** is the number of 201 reserves above the seeded stock. Holds last 5 minutes, longer than any run, so none expire during a run and the count is exact.

[seed.sh](seed.sh) seeds the products through `POST /api/eval/setup` and saves each product's users and tokens to a local file for the script. Those files are git-ignored.

## How to run it

You need [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) and `curl`. Run from this folder.

The smaller version for re-running (100 units, about 30 s):

```
S=small-$(date +%s)
sh seed.sh https://34-126-211-8.sslip.io $S 1 100 2000
k6 run -e STORE=$S -e PRODUCTS=1 -e STOCK=100 -e RATE=200 -e RAMP=10s -e HOLD=20s flash-sale.js
```

The headline run (4 products × 1,000 units, 75 s):

```
S=load-$(date +%s)
sh seed.sh https://34-126-211-8.sslip.io $S 4 1000 10000
k6 run -e STORE=$S -e PRODUCTS=4 -e STOCK=1000 -e RATE=500 -e RAMP=15s -e HOLD=60s flash-sale.js
```

Add `-e BASE_URL=...` to point it at another deployment, and `-e NAME=...` to name the result file in `results/`. For rates above a few hundred a second, raise the open-file limit first (`ulimit -n 65535`).

## Setup

- **Server:** the live deployment, one GCP e2-standard-4 VM (4 vCPU, 16 GB) in asia-south2-b. All 18 containers share it: the services, Postgres, Redis, Redpanda, Caddy and the monitoring stack.
- **Load generator:** a separate e2-standard-4 VM in the same zone, running k6 v2.4.0. The network round trip between the two VMs is 0.8 ms, so the times below are almost entirely the server's.
- **Date:** 27 Dec 2026.

## Results

### Headline: 500 requests a second

```
store load-090832, 4 products x 1000 units, target 500 req/s
requests: 37748 in 75.0 s = 503 req/s overall
p95: products 8.2 ms, reserve 38.2 ms, checkout 159.9 ms, all 56.5 ms
errors (5xx, timeouts, other): 0.000% of requests
reserve: 201=4000 409=2749 429=0 other=0
checkout: ok=4000 other=0
oversell seen by k6: 0 (holds 4000 of 4000 units)
```

After the run, Postgres agreed. For each of the 4 products:
- 1,000 seeded and 1,000 sold, with `available + reserved + sold - seeded = 0`
- 1,000 confirmed reservations and 1,000 confirmed orders

The `blinkut_oversell_units` and `blinkut_ledger_mismatch_products` gauges read 0 across every store, including all the overload runs below.

### Every run

Each run seeds 4 products × 1,000 units, except the small run. "Got" is the measured rate over the whole run, ramp included.

| Target req/s | Got | p95 products | p95 reserve | p95 checkout | Errors | 201 / 409 / 429 | Oversell | Caddy config |
|---|---|---|---|---|---|---|---|---|
| 200 (small) | 170 | 2.6 ms | 7.0 ms | 23.6 ms | 0% | 100 / 899 / 0 | 0 | final |
| **500** | **503** | **8.2 ms** | **38.2 ms** | **159.9 ms** | **0%** | 4000 / 2749 / 0 | **0** | final |
| 600 | 625 | 61.6 ms | 150.5 ms | 1,042 ms | 0% | 4000 / 199 / 0 | 0 | first |
| 700 | 665 | 666 ms | 1,234 ms | 13,543 ms | 0.05% | 4000 / 4471 / 0 | 0 | final |
| 850 | 806 | 339 ms | 488 ms | 6,692 ms | 0.003% | 4000 / 6839 / 0 | 0 | final |
| 1,000 | 571 | 9,085 ms | 9,706 ms | 15,546 ms | 0% | 4000 / 1360 / 0 | 0 | first |
| 1,500 | 831 | 12,383 ms | 14,102 ms | 10,888 ms | 0.03% | 4000 / 15307 / 0 | 0 | first |
| 1,500 | 1,142 | 5,199 ms | 5,302 ms | 9,358 ms | 0.03% | 4000 / 16722 / 53 | 0 | final |
| 3,000 | 758 | 16,367 ms | 18,665 ms | 21,159 ms | 0.92% | 4000 / 19620 / 1956 | 0 | first |

Raw k6 output for each run is in [results/](results/): `<name>.log` is what k6 printed, and `<name>.json` is its full summary.

"First" and "final" are the gateway config. The final one lets Caddy keep up to 512 idle connections per service instead of 32. At 1,500 req/s that raised throughput from 831 to 1,142 req/s and cut p95 by about half.

## What this shows

- **Up to about 500 req/s on this VM, every target is met:** p95 under 300 ms on every route, 0 errors, 0 oversell.
- **Past that, it slows down but stays correct.** Even with 3,000 req/s offered, there was no oversell in any run, errors stayed under 1%, and the stock ledger balanced. Requests queue rather than fail, and the guard sheds load with 429 and `Retry-After` when the queue grows.
- **The runs above capacity are noisy.** For example, 700 came out slower than 850. Once the CPU is full, small differences in timing change how long the queue gets.

## What breaks first, and what we'd do at 10×

The limit is CPU. The server is one 4 vCPU VM running everything.

**Who used the CPU** at 1,500 req/s (`docker stats`, out of 400%):
- Caddy, mostly TLS: 145%
- Postgres: 86%
- catalog: 47%
- inventory: 33%
- restock: 20%
- payment mock: 18%

**Checkout slows first.** In the run aimed at 700 req/s, Prometheus showed:
- **checkout:** p95 at 5 s (the top of its histogram) on both `/api/checkout` and the payment webhook, at only about 48 checkouts a second
- **inventory** calls that checkout makes: 0.24 s and 0.48 s

Each sale sets off the longest chain in the system:
- checkout's own queries
- an inventory call
- an outbox row, then the relay, Redpanda and the payment mock
- the signed webhook
- the inventory confirm
- three consumers (notifier, restock, catalog)

All of that competes for the same 4 vCPUs.

**What we'd do at 10×,** in order:
1. Move Postgres to its own machine, then add read replicas for the catalog's cold reads.
2. Put Caddy, or a managed load balancer that handles TLS, on its own machine, and run more service replicas behind it (the Compose file already scales with `--scale`).
3. Move the monitoring stack off the main VM.
4. Profile Postgres with `pg_stat_statements`. Its table statistics showed repeated full scans of `checkout.orders`, `inventory.outbox` and `inventory.stock` during the runs. Those scans were small (about 10,000 rows a second together), and we haven't traced which queries caused them.
5. Shard hot products across stock rows only if one product's single row becomes the limit. At these rates it isn't.

The correctness rules don't change with scale. Postgres stays the only thing that decides stock, and each reserve is one conditional update.
