-- Inventory owns this schema. Every statement is safe to run again:
-- the service applies this file on every start.

CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE IF NOT EXISTS inventory.products (
  store_id   text    NOT NULL,
  product_id text    NOT NULL,
  name       text    NOT NULL,
  price      integer NOT NULL CHECK (price >= 0), -- paise
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS inventory.stock (
  store_id   text    NOT NULL,
  product_id text    NOT NULL,
  available  integer NOT NULL CHECK (available >= 0),
  reserved   integer NOT NULL CHECK (reserved >= 0),
  sold       integer NOT NULL CHECK (sold >= 0),
  seeded     integer NOT NULL CHECK (seeded >= 0), -- stock set by the last eval setup
  version    bigint  NOT NULL DEFAULT 0,           -- only ever goes up
  PRIMARY KEY (store_id, product_id),
  FOREIGN KEY (store_id, product_id) REFERENCES inventory.products,
  -- The rule that must never break, enforced by Postgres itself.
  CHECK (available + reserved + sold = seeded)
);

CREATE TABLE IF NOT EXISTS inventory.reservations (
  id         uuid        PRIMARY KEY,
  user_id    text        NOT NULL,
  store_id   text        NOT NULL,
  product_id text        NOT NULL,
  qty        integer     NOT NULL CHECK (qty > 0),
  status     text        NOT NULL CHECK (status IN ('HELD', 'PAYING', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
  order_id   uuid,
  expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (store_id, product_id) REFERENCES inventory.stock
);

-- The sweeper looks only at open holds, oldest expiry first.
CREATE INDEX IF NOT EXISTS reservations_open_by_expiry
  ON inventory.reservations (expires_at) WHERE status IN ('HELD', 'PAYING');
-- Eval setup releases the open holds of one product.
CREATE INDEX IF NOT EXISTS reservations_by_product
  ON inventory.reservations (store_id, product_id, status);

CREATE TABLE IF NOT EXISTS inventory.outbox (
  id             bigserial   PRIMARY KEY,
  event_id       uuid        NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  topic          text        NOT NULL,
  key            text        NOT NULL,
  type           text        NOT NULL,
  version        bigint      NOT NULL,
  correlation_id text,
  data           jsonb       NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  sent_at        timestamptz -- set by the relay (Saturday) once Redpanda accepts the event
);

CREATE INDEX IF NOT EXISTS outbox_unsent ON inventory.outbox (id) WHERE sent_at IS NULL;

-- Where each store is, for "fulfil from the nearest store that has stock". The record of
-- truth; Redis keeps a geo index of it (stores:geo), rebuilt from here at start.
CREATE TABLE IF NOT EXISTS inventory.store_locations (
  store_id text             PRIMARY KEY,
  lat      double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
  lng      double precision NOT NULL CHECK (lng BETWEEN -180 AND 180)
);
