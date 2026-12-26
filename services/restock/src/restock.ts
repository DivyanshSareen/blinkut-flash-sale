// Restock worker (bonus): suggests how many units to order, from sales velocity.
// It reads events only, never inventory's tables, so it can't affect stock.
//   orders.events    order.confirmed -> units sold per minute (workers.sales_by_minute)
//   inventory.events stock.changed   -> latest available count (workers.stock_levels)
// GET /api/stores/:storeId/restock turns those into one suggestion per product:
//   per_minute    = units sold in the last WINDOW minutes / WINDOW
//   minutes_left  = available / per_minute            (null when nothing has sold)
//   suggested_qty = ceil(per_minute * COVER) - available, never below 0
// so that stock lasts another COVER minutes at the current rate.

import Fastify from 'fastify';
import { fastifyOptions, observe } from '../../shared/observability.ts';
import { createPool, withTransaction, applySchema } from '../../shared/db.ts';
import { createKafka, ensureTopics } from '../../shared/kafka.ts';
import { runConsumer, type Envelope } from '../../shared/consumer.ts';
import { isId } from '../../shared/validate.ts';
import { log } from '../../shared/log.ts';

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

const PORT = Number(process.env.PORT ?? 3000);
const WINDOW_MIN = Number(process.env.RESTOCK_WINDOW_MIN ?? 15); // how far back to count sales
const COVER_MIN = Number(process.env.RESTOCK_COVER_MIN ?? 60); // how long stock should last
const CONSUMER = 'restock';

const pool = createPool(required('DATABASE_URL'), 5, 'workers');
// Lock 3, the same as the notifier: one lock for the workers schema.
await applySchema(pool, new URL('../schema.sql', import.meta.url), 3);

// A paid order: add its units to the minute it was confirmed. processed_events, in the same
// transaction, makes a repeated event count once.
async function recordSale(event: Envelope): Promise<void> {
  const { store_id, product_id, qty } = event.data;
  const counted = await withTransaction(pool, async (client) => {
    const seen = await client.query(
      'INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [CONSUMER, event.event_id]);
    if (seen.rowCount === 0) return false;
    await client.query(
      `INSERT INTO sales_by_minute (store_id, product_id, minute, qty)
       VALUES ($1, $2, date_trunc('minute', $3::timestamptz), $4)
       ON CONFLICT (store_id, product_id, minute) DO UPDATE SET qty = sales_by_minute.qty + EXCLUDED.qty`,
      [store_id, product_id, event.occurred_at, qty]);
    return true;
  });
  if (!counted) log('info', 'duplicate event, skipped', { event_id: event.event_id, order_id: event.data.order_id });
}

// New stock count: keep it only if its version is newer than the one we have. Safe to
// repeat, so it needs no processed_events row.
async function recordStock(event: Envelope): Promise<void> {
  const { store_id, product_id, available } = event.data;
  await pool.query(
    `INSERT INTO stock_levels (store_id, product_id, available, version) VALUES ($1, $2, $3, $4)
     ON CONFLICT (store_id, product_id) DO UPDATE
       SET available = EXCLUDED.available, version = EXCLUDED.version, updated_at = now()
       WHERE stock_levels.version < EXCLUDED.version`,
    [store_id, product_id, available, event.version]);
}

const round = (n: number, places: number) => Math.round(n * 10 ** places) / 10 ** places;

const app = Fastify(fastifyOptions());
observe(app); // logs, correlation IDs and /metrics; before any route

app.get('/health', async (_req, reply) => {
  try {
    await pool.query('SELECT 1');
    return reply.send({ status: 'ok' });
  } catch {
    return reply.code(503).send({ status: 'db_unavailable' });
  }
});

app.get<{ Params: { storeId: string } }>('/api/stores/:storeId/restock', async (req, reply) => {
  const store = req.params.storeId;
  if (!isId(store)) return reply.send([]); // no store can have such an id
  const { rows } = await pool.query(
    `SELECT s.product_id, s.available, COALESCE(sum(m.qty), 0)::int AS sold
       FROM stock_levels s
       LEFT JOIN sales_by_minute m
         ON m.store_id = s.store_id AND m.product_id = s.product_id
        AND m.minute > now() - make_interval(mins => $2)
      WHERE s.store_id = $1
      GROUP BY s.product_id, s.available`,
    [store, WINDOW_MIN]);
  const items = rows.map((r) => ({
    store_id: store,
    product_id: r.product_id,
    available: r.available,
    sold_in_window: r.sold,
    per_minute: round(r.sold / WINDOW_MIN, 2),
    // Whole numbers first, so the suggestion has no rounding error.
    minutes_left: r.sold === 0 ? null : round((r.available * WINDOW_MIN) / r.sold, 1),
    suggested_qty: Math.max(0, Math.ceil((r.sold * COVER_MIN) / WINDOW_MIN) - r.available),
  }));
  // Soonest to run out first; products with no sales last.
  items.sort((a, b) =>
    (a.minutes_left ?? Infinity) - (b.minutes_left ?? Infinity) || a.product_id.localeCompare(b.product_id));
  return reply.send(items);
});

const kafka = createKafka(required('KAFKA_BROKERS'), 'restock');
await ensureTopics(kafka);
// Two groups, one per topic. fromBeginning: a brand-new worker rebuilds from history.
const consumers = [
  await runConsumer({
    kafka, groupId: 'restock-orders', topic: 'orders.events', fromBeginning: true,
    handle: async (event) => { if (event.type === 'order.confirmed') await recordSale(event); },
  }),
  await runConsumer({
    kafka, groupId: 'restock-stock', topic: 'inventory.events', fromBeginning: true,
    handle: async (event) => { if (event.type === 'stock.changed') await recordStock(event); },
  }),
];

await app.listen({ host: '0.0.0.0', port: PORT });
log('info', 'restock worker started', { window_min: WINDOW_MIN, cover_min: COVER_MIN });

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    for (const c of consumers) await c.disconnect();
    await app.close();
    await pool.end();
    process.exit(0);
  });
}
