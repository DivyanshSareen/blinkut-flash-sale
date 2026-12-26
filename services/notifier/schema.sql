-- Workers own this schema. Every statement is safe to run again:
-- the notifier applies this file on every start.

CREATE SCHEMA IF NOT EXISTS workers;

-- Events a consumer has already handled, so a repeat is recognised and skipped.
-- Keyed by consumer too, because several workers read the same events. The restock worker
-- creates the same table (restock/schema.sql) if it starts first.
CREATE TABLE IF NOT EXISTS workers.processed_events (
  consumer     text        NOT NULL,
  event_id     uuid        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- What would be emailed or texted to the buyer. Nothing is really sent.
CREATE TABLE IF NOT EXISTS workers.notifications (
  id             bigserial   PRIMARY KEY,
  event_id       uuid        NOT NULL UNIQUE,
  order_id       uuid        NOT NULL,
  user_id        text        NOT NULL,
  kind           text        NOT NULL CHECK (kind IN ('confirmed', 'cancelled')),
  message        text        NOT NULL,
  correlation_id text,
  created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS notifications_order ON workers.notifications (order_id);
