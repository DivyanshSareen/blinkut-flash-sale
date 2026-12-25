# Blinkut Flash Sale

Solo contest project. Submission closes 27 Dec 2026, 11:59 PM IST.
Read `DESIGN.md` before planning or writing code. It is the source of truth; if you want to depart from it, say why and ask first.

## How to work with me

- Half the score is a 20-minute walkthrough where I must explain every line. Prefer plain, short code over clever code, and add no library without telling me why.
- Build one slice at a time, in the order of the build plan in `DESIGN.md`. Stop after each slice.
- After each slice, explain in plain words: what each file does, what could race or fail, and what a judge might ask.
- Write the test for a slice with the slice. Run it and show me the real output. Never report a number you did not measure.

## Contract the judges' tests use: do not change

- `POST /api/eval/setup` with `{"store_id","product_id","stock","users"}` returns `{"users":[{"id","token"}]}`. Enabled by the `EVAL_MODE` env flag.
- `POST /api/cart/reserve` with `{"store_id","product_id","qty"}` returns `{"reservation_id"}`. 409 when sold out; 429 with `Retry-After` when shedding load.
- `POST /api/checkout` with `{"reservation_id"}` and an `Idempotency-Key` header returns the order with `id` and `status`.
- `GET /api/orders/:id` returns `status`, which is `CONFIRMED` once paid.
- `GET /api/stores/:storeId/products` lists products.
- `POST /api/payments/webhook` is signed: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. The deployment's secret is `whsec_aiopen_r2_test`, read from an env variable.

## Rules that must never break

- `available + reserved + sold = seeded stock`, always. Postgres decides stock; Redis never does.
- Services never publish to Redpanda directly. They write to their outbox in the same transaction as the state change.
- State changes are conditional updates (`WHERE status = <expected>`), and every step is safe to repeat.
- `/internal` routes are blocked in Caddy and need a service token.
- No real secrets in the repo, which is public. Commit `.env.example`, not `.env`.

## Stack

TypeScript, Fastify, Postgres, Redis, Redpanda and Caddy, run with Docker Compose. The same Compose setup runs locally and on the VM (Debian 13).
