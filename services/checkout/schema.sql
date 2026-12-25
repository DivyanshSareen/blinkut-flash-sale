-- Checkout owns this schema. Every statement is safe to run again:
-- the service applies this file on every start.

CREATE SCHEMA IF NOT EXISTS checkout;

CREATE TABLE IF NOT EXISTS checkout.orders (
  id             uuid        PRIMARY KEY,
  user_id        text        NOT NULL,
  reservation_id uuid        NOT NULL UNIQUE, -- one order per reservation, whatever the key
  store_id       text        NOT NULL,
  product_id     text        NOT NULL,
  qty            integer     NOT NULL CHECK (qty > 0),
  amount         integer     NOT NULL CHECK (amount >= 0), -- paise
  status         text        NOT NULL CHECK (status IN ('PENDING_PAYMENT', 'PAID', 'CONFIRMED', 'CANCELLED', 'REFUNDED')),
  cancel_reason  text,
  released_at    timestamptz, -- when inventory took the hold back after a cancel
  correlation_id text,
  created_at     timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now()
);

-- The recovery loop looks for unfinished orders.
CREATE INDEX IF NOT EXISTS orders_unfinished
  ON checkout.orders (status, created_at) WHERE status IN ('PENDING_PAYMENT', 'PAID');
CREATE INDEX IF NOT EXISTS orders_unreleased
  ON checkout.orders (id) WHERE status IN ('CANCELLED', 'REFUNDED') AND released_at IS NULL;

-- One row per (user, Idempotency-Key). The first request claims the key with a 30 s lock;
-- the final response is stored so a repeat gets exactly the same answer.
CREATE TABLE IF NOT EXISTS checkout.idempotency_keys (
  user_id         text        NOT NULL,
  key             text        NOT NULL,
  request_hash    text        NOT NULL, -- sha256 of the reservation id
  order_id        uuid        NOT NULL, -- chosen at claim time, reused by a retry after a crash
  locked_until    timestamptz,
  response_status integer,
  response_body   jsonb,
  created_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

-- Every webhook event seen, so a repeat is recognised and ignored.
CREATE TABLE IF NOT EXISTS checkout.webhook_events (
  event_id    text        PRIMARY KEY,
  order_id    uuid        NOT NULL,
  outcome     text        NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS checkout.outbox (
  id             bigserial   PRIMARY KEY,
  event_id       uuid        NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  topic          text        NOT NULL,
  key            text        NOT NULL,
  type           text        NOT NULL,
  version        bigint,     -- only stock events need a version; order events leave it empty
  correlation_id text,
  data           jsonb       NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  sent_at        timestamptz
);

CREATE INDEX IF NOT EXISTS checkout_outbox_unsent ON checkout.outbox (id) WHERE sent_at IS NULL;
