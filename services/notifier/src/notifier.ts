// Notification worker: reads orders.events and records one notification per confirmed or
// cancelled order. Nothing is really emailed; the row and the log line stand in for that.
// Repeats (the relay delivers at least once) are skipped through processed_events, in the
// same transaction as the notification, so a crash can never leave one without the other.

import { createPool, withTransaction, applySchema } from '../../shared/db.ts';
import { createKafka, ensureTopics } from '../../shared/kafka.ts';
import { runConsumer, type Envelope } from '../../shared/consumer.ts';
import { log } from '../../shared/log.ts';

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

const CONSUMER = 'notifier';
const pool = createPool(required('DATABASE_URL'), 5, 'workers');
await applySchema(pool, new URL('../schema.sql', import.meta.url), 3);

function messageFor(event: Envelope): { kind: 'confirmed' | 'cancelled'; message: string } | null {
  const d = event.data;
  if (event.type === 'order.confirmed') {
    return { kind: 'confirmed', message: `Your order ${d.order_id} is confirmed: ${d.qty} x ${d.product_id}.` };
  }
  if (event.type === 'order.cancelled') {
    return { kind: 'cancelled', message: `Your order ${d.order_id} was cancelled (${d.reason}).` };
  }
  return null;
}

async function handle(event: Envelope): Promise<void> {
  const note = messageFor(event);
  if (!note) return;
  const isNew = await withTransaction(pool, async (client) => {
    const seen = await client.query(
      'INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [CONSUMER, event.event_id]);
    if (seen.rowCount === 0) return false;
    await client.query(
      `INSERT INTO notifications (event_id, order_id, user_id, kind, message, correlation_id)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [event.event_id, event.data.order_id, event.data.user_id, note.kind, note.message, event.correlation_id]);
    return true;
  });
  if (isNew) {
    log('info', 'notification sent', { event_id: event.event_id, order_id: event.data.order_id, kind: note.kind, correlation_id: event.correlation_id });
  } else {
    log('info', 'duplicate event, skipped', { event_id: event.event_id, order_id: event.data.order_id });
  }
}

const kafka = createKafka(required('KAFKA_BROKERS'), 'notifier');
await ensureTopics(kafka);
const consumer = await runConsumer({ kafka, groupId: 'notifications', topic: 'orders.events', fromBeginning: true, handle });
log('info', 'notifier started');

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    await consumer.disconnect();
    await pool.end();
    process.exit(0);
  });
}
