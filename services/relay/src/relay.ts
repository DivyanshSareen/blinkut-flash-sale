// Outbox relay: the only code that publishes to Redpanda. One runs per schema
// (SCHEMA=inventory or checkout). It sends unsent outbox rows in id order, waits until
// Redpanda has accepted them on every replica (acks: all), and only then marks them sent.
//
// Delivery is at least once: if the relay dies after sending but before marking, those
// rows are sent again on restart. Consumers handle that with event_id or the stock version.

import { createPool } from '../../shared/db.ts';
import { createKafka, ensureTopics } from '../../shared/kafka.ts';
import { log, sleep } from '../../shared/log.ts';

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

const schema = required('SCHEMA');
const LOCK_IDS: Record<string, number> = { inventory: 101, checkout: 102 };
if (!(schema in LOCK_IDS)) throw new Error(`unknown SCHEMA ${schema}`);

const BATCH = 500; // rows per send
const IDLE_MS = 200; // wait when there is nothing to send

const pool = createPool(required('DATABASE_URL'), 2, schema);
const kafka = createKafka(required('KAFKA_BROKERS'), `${schema}-relay`);

type OutboxRow = {
  id: string; event_id: string; topic: string; key: string; type: string;
  version: string | null; correlation_id: string | null; data: object; created_at: Date;
};

// The envelope from DESIGN.md. event_id is the outbox row's, so a resend has the same id.
function envelope(row: OutboxRow) {
  return {
    event_id: row.event_id,
    type: row.type,
    schema_version: 1,
    occurred_at: row.created_at.toISOString(),
    correlation_id: row.correlation_id,
    key: row.key,
    version: row.version === null ? null : Number(row.version),
    data: row.data,
  };
}

let stopped = false;
for (const signal of ['SIGTERM', 'SIGINT'] as const) process.once(signal, () => { stopped = true; });

await ensureTopics(kafka);
// Idempotent producer: retries inside the client cannot duplicate or reorder messages.
const producer = kafka.producer({ kafkaJS: { acks: -1, idempotent: true } });
await producer.connect();

// Only one relay per schema may send, or two could interleave and break id order.
// A Postgres advisory lock, held by this connection for as long as it lives, decides
// which one. If the connection drops, the lock is gone too, so this process exits and
// Docker restarts it as a standby.
const lockClient = await pool.connect();
lockClient.on('error', (err) => { log('error', 'lock connection lost, exiting', { err: String(err) }); process.exit(1); });
while (!stopped) {
  const { rows: [{ ok }] } = await lockClient.query('SELECT pg_try_advisory_lock($1) AS ok', [LOCK_IDS[schema]]);
  if (ok) break;
  log('info', 'another relay holds the lock, standing by', { schema });
  await sleep(2000);
}
if (!stopped) log('info', 'relay started, holding the lock', { schema });

while (!stopped) {
  try {
    const { rows } = await pool.query<OutboxRow>(
      `SELECT id, event_id, topic, key, type, version, correlation_id, data, created_at
         FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT ${BATCH}`);
    if (rows.length === 0) {
      await sleep(IDLE_MS);
      continue;
    }

    // Group by topic, keeping id order inside each topic.
    const byTopic = new Map<string, { key: string; value: string }[]>();
    for (const row of rows) {
      if (!byTopic.has(row.topic)) byTopic.set(row.topic, []);
      byTopic.get(row.topic)!.push({ key: row.key, value: JSON.stringify(envelope(row)) });
    }
    await producer.sendBatch({ topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })) });

    await pool.query('UPDATE outbox SET sent_at = now() WHERE id = ANY($1::bigint[])', [rows.map((r) => r.id)]);
    log('info', 'sent', { schema, count: rows.length, last_id: rows[rows.length - 1].id });
  } catch (err) {
    // Nothing was marked sent, so the same rows go again on the next try.
    log('warn', 'send failed, retrying', { schema, err: String(err) });
    await sleep(1000);
  }
}

await producer.disconnect();
lockClient.release();
await pool.end();
process.exit(0);
