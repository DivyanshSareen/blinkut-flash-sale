# Events

Every event the services publish: who writes it, who reads it, and what's in it.
The HTTP API is in [openapi.yaml](openapi.yaml).

## How events are published

- **No dual writes.** A service never sends to Redpanda directly. It inserts the event into its own `outbox` table in the same transaction as the state change, so the change and the event are saved together or not at all.
- **The relay** (one per schema: `inventory` and `checkout`) sends unsent outbox rows in id order and waits until Redpanda has written them to disk (`acks=all`, idempotent producer, `write.caching=false`). Then it marks them sent. If it crashes in between, the row is sent again with the **same `event_id`**, so delivery is at least once and consumers drop repeats.
- **Only one relay per schema sends.** A Postgres advisory lock picks it; a second copy waits as a standby. Two senders could interleave and break the order.

## Envelope

Every message on every topic has this shape. The message key is the same as `key`.

```json
{
  "event_id": "8d0f5c3a-6a43-4c1e-9a77-2b1f6d1e0c55",
  "type": "stock.changed",
  "schema_version": 1,
  "occurred_at": "2026-12-27T14:30:00.123Z",
  "correlation_id": "b2c4e6a8-...",
  "key": "store-1:flash-deal",
  "version": 42,
  "data": { "store_id": "store-1", "product_id": "flash-deal", "available": 41, "reason": "reserved" }
}
```

| Field | Type | Meaning |
|---|---|---|
| `event_id` | uuid | Unique per event. Stays the same on a resend, so consumers use it to drop duplicates. |
| `type` | string | One of the types below. |
| `schema_version` | integer | `1` for every event today. A breaking change to `data` would add a new version, and consumers would accept both until all producers move. |
| `occurred_at` | ISO 8601 | When the state change committed (the outbox row's time). |
| `correlation_id` | string or null | The request that caused it, for tracing across services. Null only for the inventory sweeper's expiries, which no request caused. |
| `key` | string | The message key. It decides the partition, and so the order (see topics). |
| `version` | integer or null | The stock row's version for inventory events, which rises with every change. Null for checkout events. |
| `data` | object | Depends on `type`; see below. |

## Topics

| Topic | Key | Partitions | Kept | Producers | Consumer groups |
|---|---|---|---|---|---|
| `inventory.events` | `store:product` | 3 | forever | inventory | `catalog`, `restock-stock` |
| `orders.events` | `store:product` | 3 | broker default | checkout | `notifications`, `restock-orders` |
| `payments.commands` | `order_id` | 3 | broker default | checkout | `payment-mock` |

- **Order per product.** All events for one store and product share a key, so they land in the same partition and are read in the order they were written.
- **Replay.** `inventory.events` is kept forever, so the catalog can be rebuilt from scratch by reading it from the start (`node catalog/src/replay.ts`).

## Event types

### `product.upserted`

`inventory.events`. Written by eval setup when it creates or resets a product.

| Field | Type | Meaning |
|---|---|---|
| `store_id` | string | |
| `product_id` | string | |
| `name` | string | |
| `price` | integer | Paise per unit |

`version` is the stock version at that moment. Read by the **catalog**, which stores the name and price if `version` is newer than what it has.

### `stock.changed`

`inventory.events`. Written in the same statement as every change to `available`.

| Field | Type | Meaning |
|---|---|---|
| `store_id` | string | |
| `product_id` | string | |
| `available` | integer | Units available after this change |
| `reason` | string | `eval_setup`, `reserved`, `released` (an order was cancelled) or `expired` (the sweeper returned an overdue hold) |

`version` is the stock row's version after the change. Confirming a sale writes no `stock.changed`, because it moves units from reserved to sold and `available` does not change.

Read by:
- **catalog:** writes `available` to Redis only if `version` is newer than the stored one (one Lua compare-and-set), so repeats and replays are harmless.
- **restock (`restock-stock`):** keeps `stock_levels`, with the same newer-version rule.

### `order.confirmed`

`orders.events`. Written when an order moves from `PAID` to `CONFIRMED`.

| Field | Type | Meaning |
|---|---|---|
| `order_id` | uuid | |
| `user_id` | string | |
| `store_id` | string | |
| `product_id` | string | |
| `qty` | integer | |

Read by:
- **notifier:** sends the "order confirmed" notification.
- **restock (`restock-orders`):** adds `qty` to that minute's sales.

Both record `event_id` in `processed_events` in the same transaction as their own write, so a repeat changes nothing.

### `order.cancelled`

`orders.events`. Written when an order ends without a sale.

| Field | Type | Meaning |
|---|---|---|
| `order_id` | uuid | |
| `user_id` | string | |
| `reason` | string | `payment_failed`, `payment_timeout` (no webhook within 120 s) or `hold_expired` (paid, but the hold ran out first; a refund follows) |

Read by the **notifier**, which sends the "order cancelled" notification, deduplicated by `event_id`.

### `payment.requested`

`payments.commands`. Written with the new order at checkout.

| Field | Type | Meaning |
|---|---|---|
| `order_id` | uuid | |
| `amount` | integer | Paise: qty × price from Postgres. The client never sends a price. |
| `store_id` | string | |

Read by the **payment mock**, which posts a signed webhook after `PAYMENT_DELAY_MS`. The webhook's `event_id` is `mock-<order_id>`, so a repeated command produces a repeated webhook, which checkout ignores.

### `payment.refund_requested`

`payments.commands`. Written when money must go back.

| Field | Type | Meaning |
|---|---|---|
| `order_id` | uuid | |
| `amount` | integer | Paise |
| `reason` | string | `hold_expired` (paid after the hold ran out) or `paid_after_cancel` (a success webhook arrived after the order was cancelled) |

Read by the **payment mock**, which logs the refund.

## Consumers and failures

- **Idempotent.** Each consumer either uses the stock `version` (catalog, restock-stock) or records `event_id` in `processed_events` (notifier, restock-orders). Delivering an event twice changes nothing.
- **Retries** (catalog, notifier and both restock groups). A failing event is tried 3 times, 200 ms and 400 ms apart.
- **Dead-letter queue.** After the 3rd failure, the event goes to `<topic>.dlq` (`inventory.events.dlq` or `orders.events.dlq`, kept forever) with the same key, and the consumer moves on, so one bad event never blocks the partition. A message that isn't valid JSON can never succeed, so it goes there at once. Each dead-letter message is JSON:

  ```json
  {"event": { "...": "the original envelope, unchanged (null if it wasn't JSON)" },
   "raw": null, "topic": "orders.events", "partition": 1, "offset": "5123",
   "group": "notifications", "error": "error: null value in column \"order_id\" ...",
   "attempts": 3, "failed_at": "2026-12-27T09:42:15.727Z"}
  ```

  `raw` holds the message text when it wasn't JSON. The count per topic is the `blinkut:dlq_messages` metric, shown on the dashboard.
- **Replay.** `docker compose run --rm --no-deps notifier node shared/dlq-replay.ts orders.events` sends every dead letter not yet replayed back to its topic, with its original key and `event_id`, and then stops. Its own consumer group commits after each send, so running it twice replays nothing new. Every group on the topic sees the event again; those that handled it before skip it (idempotency), and one that fails again sends it back to the queue.
- **Offsets** are committed only after the handler finishes or the dead-letter write succeeds, so a crash means the event is read again, never lost.

## Payment webhook (inbound)

The provider's webhook is an HTTP call, not a broker event. Its body and signature are documented under `POST /api/payments/webhook` in [openapi.yaml](openapi.yaml).
