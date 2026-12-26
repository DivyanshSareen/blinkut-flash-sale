-- The restock worker's tables, in the workers schema. Every statement is safe to run again:
-- the worker applies this file on every start.

CREATE SCHEMA IF NOT EXISTS workers;

-- Shared with the notifier (same definition in notifier/schema.sql): whichever worker
-- starts first creates it. Both use the same schema lock, so they never create it at once.
CREATE TABLE IF NOT EXISTS workers.processed_events (
  consumer     text        NOT NULL,
  event_id     uuid        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Units sold per product per minute, from order.confirmed. The minute is when the order
-- was confirmed (the event's occurred_at), so a late or replayed event lands in the right
-- minute.
CREATE TABLE IF NOT EXISTS workers.sales_by_minute (
  store_id   text        NOT NULL,
  product_id text        NOT NULL,
  minute     timestamptz NOT NULL,
  qty        int         NOT NULL,
  PRIMARY KEY (store_id, product_id, minute)
);

-- The latest available count per product, from stock.changed. version only goes up, so an
-- old event delivered again can't overwrite newer stock.
CREATE TABLE IF NOT EXISTS workers.stock_levels (
  store_id   text        NOT NULL,
  product_id text        NOT NULL,
  available  int         NOT NULL,
  version    bigint      NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);
