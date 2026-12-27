// Dead-letter queue tests (G2). An event a consumer can't handle after 3 tries goes to
// <topic>.dlq, wrapped with which group failed and why, and the partition moves on.
// A replay command sends dead-lettered events back to their topic, each once.
// They write to Redpanda and read Postgres, so they need the local stack and Docker.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { api, db, newId, waitFor, topicMessages, NEEDS_DB } from './helpers.ts';

after(() => db?.end());

const repoRoot = new URL('..', import.meta.url);
function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', ...args], { cwd: repoRoot, encoding: 'utf8' });
}

// Writes one message straight to a topic.
function produce(topic: string, key: string, value: string): void {
  execFileSync('docker', ['compose', 'exec', '-T', 'redpanda', 'rpk', 'topic', 'produce', topic, '-k', key],
    { cwd: repoRoot, input: value + '\n', encoding: 'utf8' });
}

function orderConfirmed(key: string, data: Record<string, unknown>) {
  return {
    event_id: randomUUID(), type: 'order.confirmed', schema_version: 1, occurred_at: new Date().toISOString(),
    correlation_id: null, key, version: null, data,
  };
}

async function notificationsFor(orderId: string): Promise<any[]> {
  const { rows } = await db!.query('SELECT * FROM workers.notifications WHERE order_id = $1', [orderId]);
  return rows;
}

// The dead-letter entries written since sinceMs for one group.
function deadLetters(topic: string, sinceMs: number, group: string) {
  return topicMessages(`${topic}.dlq`, sinceMs).filter((m) => m.value.group === group);
}

function replay(topic: string): string {
  return compose('run', '--rm', '--no-deps', '-T', 'notifier', 'node', 'shared/dlq-replay.ts', topic);
}

test('D1 an event the notifier keeps failing on goes to orders.events.dlq, and later events still flow', { skip: NEEDS_DB }, async () => {
  const since = Date.now();
  const key = `${newId('d1')}:p`;
  // No order_id or user_id: the notifier's insert fails every time (NOT NULL).
  const poison = orderConfirmed(key, { store_id: 'd1', product_id: 'p', qty: 1 });
  const good = orderConfirmed(key, { order_id: randomUUID(), user_id: 'd1-user', store_id: 'd1', product_id: 'p', qty: 1 });
  produce('orders.events', key, JSON.stringify(poison));
  produce('orders.events', key, JSON.stringify(good)); // same key, so same partition, right behind it

  let entry: any;
  await waitFor('the poison event in orders.events.dlq', async () => {
    entry = deadLetters('orders.events', since, 'notifications').find((m) => m.value.event?.event_id === poison.event_id);
    return Boolean(entry);
  }, 20_000);
  assert.equal(entry.key, key, 'same key as the original');
  assert.deepEqual(entry.value.event, poison, 'the original event, unchanged');
  assert.equal(entry.value.topic, 'orders.events');
  assert.equal(entry.value.attempts, 3);
  assert.match(entry.value.error, /null value|not-null|order_id/i, `says why: ${entry.value.error}`);
  assert.ok(!Number.isNaN(Date.parse(entry.value.failed_at)));

  await waitFor('the next event on that partition is still handled', async () => (await notificationsFor(String(good.data.order_id))).length === 1, 20_000);
  const { rows } = await db!.query(
    `SELECT 1 FROM workers.processed_events WHERE consumer = 'notifier' AND event_id = $1`, [poison.event_id]);
  assert.equal(rows.length, 0, 'the failed event is not marked processed');
});

test('D2 a message that is not JSON goes straight to the dead-letter queue, kept as raw text', { skip: NEEDS_DB }, async () => {
  const since = Date.now();
  const key = `${newId('d2')}:p`;
  const raw = `not json { ${randomUUID()}`;
  produce('orders.events', key, raw);

  let entry: any;
  await waitFor('the raw message in orders.events.dlq', async () => {
    entry = deadLetters('orders.events', since, 'notifications').find((m) => m.value.raw === raw);
    return Boolean(entry);
  }, 20_000);
  assert.equal(entry.value.event, null);
  assert.equal(entry.value.attempts, 0, 'not retried: it can never parse');
});

test('D3 replay sends a dead-lettered event back to its topic once, and the consumer handles it', { skip: NEEDS_DB }, async () => {
  const key = `${newId('d3')}:p`;
  const event = orderConfirmed(key, { order_id: randomUUID(), user_id: 'd3-user', store_id: 'd3', product_id: 'p', qty: 1 });
  // As if the notifier had failed on it earlier (say, Postgres was down), and is fine now.
  produce('orders.events.dlq', key, JSON.stringify({
    event, raw: null, topic: 'orders.events', partition: 0, offset: '0', group: 'notifications',
    error: 'connection refused', attempts: 3, failed_at: new Date().toISOString(),
  }));

  const first = replay('orders.events');
  assert.match(first, new RegExp(event.event_id), `the replay lists it: ${first}`);
  await waitFor('the replayed event gives its notification', async () => (await notificationsFor(String(event.data.order_id))).length === 1, 20_000);

  const second = replay('orders.events');
  assert.doesNotMatch(second, new RegExp(event.event_id), 'a second run does not send it again');
  await new Promise((r) => setTimeout(r, 2000));
  assert.equal((await notificationsFor(String(event.data.order_id))).length, 1);
});

test('D4 Prometheus counts the messages in each dead-letter topic', { skip: NEEDS_DB }, async () => {
  const query = 'sum(blinkut:dlq_messages{topic="orders.events.dlq"})';
  let last: unknown;
  await waitFor('blinkut:dlq_messages for orders.events.dlq', async () => {
    const res = await api('GET', `/grafana/api/datasources/proxy/uid/prometheus/api/v1/query?query=${encodeURIComponent(query)}`);
    last = res.body?.data?.result;
    return Array.isArray(last) && last.length > 0 && Number((last as any)[0].value[1]) > 0;
  }, 45_000).catch((err) => { throw new Error(`${err.message}; last: ${JSON.stringify(last)}`); });
});
