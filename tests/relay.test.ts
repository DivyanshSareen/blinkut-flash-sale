// Outbox relay and payment mock tests: events reach Redpanda with the agreed envelope,
// in order per product, after a relay outage, and a duplicate payment request never
// pays twice. E1 also runs against the live link; the rest need the local database
// and Docker.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  db, evalSetup, newId, reserve, checkout, waitForOrderStatus, storm, countStatuses, printSummary,
  ledger, ledgerProblems, waitFor, sleep, topicMessages, UUID, NEEDS_DB,
} from './helpers.ts';

after(() => db?.end());

const repoRoot = new URL('..', import.meta.url);
function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', ...args], { cwd: repoRoot, encoding: 'utf8' });
}

// A store the payment mock pays (its id does not start with the no-pay prefix).
async function paidOrder(prefix: string) {
  const store = newId(prefix), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  assert.equal(r.status, 201, JSON.stringify(r.body));
  const c = await checkout(user.token, r.body.reservation_id);
  assert.equal(c.status, 201, JSON.stringify(c.body));
  return { store, product, user, reservationId: r.body.reservation_id, order: c.body };
}

async function outboxRows(schema: 'inventory' | 'checkout', where: string, params: unknown[]): Promise<any[]> {
  const { rows } = await db!.query(`SELECT * FROM ${schema}.outbox WHERE ${where} ORDER BY id`, params);
  return rows;
}

test('E1 checkout with no test webhook: the payment mock pays and the order becomes CONFIRMED', async () => {
  const { store, product, user, order } = await paidOrder('e1');
  const done = await waitForOrderStatus(user.token, order.id, 'CONFIRMED', 10_000);
  assert.equal(done.body.id, order.id);

  if (db) {
    const [requested] = await outboxRows('checkout', `type = 'payment.requested' AND data->>'order_id' = $1`, [order.id]);
    assert.ok(requested.sent_at, 'the relay marked payment.requested sent');
    const { rows: events } = await db.query('SELECT event_id, outcome FROM checkout.webhook_events WHERE order_id = $1', [order.id]);
    assert.deepEqual(events, [{ event_id: `mock-${order.id}`, outcome: 'success' }], 'one webhook, from the mock');
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved, sold: l.sold }, { available: 0, reserved: 0, sold: 1 });
  }
});

test('E2 events reach Redpanda with the agreed envelope, keyed as DESIGN.md says', { skip: NEEDS_DB }, async () => {
  const since = Date.now() - 1000;
  const { store, product, user, order } = await paidOrder('e2');
  await waitForOrderStatus(user.token, order.id, 'CONFIRMED', 10_000);
  const productKey = `${store}:${product}`;
  await waitFor('order.confirmed is sent', async () =>
    (await outboxRows('checkout', `type = 'order.confirmed' AND data->>'order_id' = $1 AND sent_at IS NOT NULL`, [order.id])).length === 1);

  // payments.commands, keyed by order id.
  const [outboxRow] = await outboxRows('checkout', `type = 'payment.requested' AND data->>'order_id' = $1`, [order.id]);
  const payment = topicMessages('payments.commands', since).find((m) => m.key === order.id);
  assert.ok(payment, 'payment.requested is on payments.commands');
  const env = payment.value;
  assert.deepEqual(Object.keys(env).sort(),
    ['correlation_id', 'data', 'event_id', 'key', 'occurred_at', 'schema_version', 'type', 'version']);
  assert.equal(env.event_id, outboxRow.event_id, 'the event id is the outbox row\'s, so consumers can dedupe');
  assert.equal(env.type, 'payment.requested');
  assert.equal(env.schema_version, 1);
  assert.equal(env.key, order.id);
  assert.equal(env.version, null);
  assert.ok(!Number.isNaN(Date.parse(env.occurred_at)), 'occurred_at is a timestamp');
  assert.equal(env.correlation_id, outboxRow.correlation_id);
  assert.deepEqual(env.data, { order_id: order.id, amount: 9900, store_id: store });

  // orders.events and inventory.events, keyed by store:product.
  const confirmed = topicMessages('orders.events', since).find((m) => m.value.type === 'order.confirmed' && m.value.data.order_id === order.id);
  assert.ok(confirmed, 'order.confirmed is on orders.events');
  assert.equal(confirmed.key, productKey);
  const stock = topicMessages('inventory.events', since).filter((m) => m.key === productKey);
  assert.deepEqual(stock.map((m) => m.value.type).sort(), ['product.upserted', 'stock.changed', 'stock.changed'],
    'eval setup writes product.upserted and stock.changed; the reserve writes stock.changed');
  assert.ok(stock.every((m) => Number.isInteger(m.value.version)), 'stock events carry a version');
});

test('E3 the same payment request delivered twice pays once', { skip: NEEDS_DB }, async () => {
  const { store, product, user, order } = await paidOrder('e3');
  await waitForOrderStatus(user.token, order.id, 'CONFIRMED', 10_000);

  // As if the relay crashed after sending but before marking the row sent: a second copy.
  const [first] = await outboxRows('checkout', `type = 'payment.requested' AND data->>'order_id' = $1`, [order.id]);
  await db!.query(
    `INSERT INTO checkout.outbox (topic, key, type, correlation_id, data) VALUES ($1, $2, $3, $4, $5)`,
    [first.topic, first.key, first.type, first.correlation_id, first.data]);

  // Prove the mock really sent a second webhook, then that checkout ignored it.
  await waitFor('the mock sends the webhook a second time', async () => {
    const logs = compose('logs', '--since', '2m', 'payment-mock');
    return logs.split('\n').filter((l) => l.includes(order.id) && l.includes('webhook sent')).length >= 2;
  }, 10_000);
  const { rows } = await db!.query('SELECT count(*)::int AS n FROM checkout.webhook_events WHERE order_id = $1', [order.id]);
  assert.equal(rows[0].n, 1, 'the second webhook carried the same event id and was ignored');
  assert.equal((await outboxRows('checkout', `type = 'order.confirmed' AND data->>'order_id' = $1`, [order.id])).length, 1);
  const l = (await ledger(store, product))!;
  assert.equal(l.sold, 1);
  assert.deepEqual(ledgerProblems(l), []);
});

test('E4 checkout relay down: orders wait, nothing is lost, and all confirm once it is back', { skip: NEEDS_DB }, async () => {
  const store = newId('e4'), product = newId('p');
  const users = await evalSetup(store, product, 20, 20);
  compose('stop', 'checkout-relay');
  try {
    const orders = [];
    for (const u of users) {
      const r = await reserve(u.token, store, product, 1);
      const c = await checkout(u.token, r.body.reservation_id);
      assert.equal(c.status, 201, JSON.stringify(c.body));
      orders.push({ user: u, id: c.body.id });
    }
    await sleep(1500);
    const ids = orders.map((o) => o.id);
    const unsent = await outboxRows('checkout', `type = 'payment.requested' AND data->>'order_id' = ANY($1) AND sent_at IS NULL`, [ids]);
    assert.equal(unsent.length, 20, 'with the relay down, every payment request waits in the outbox');
    const { rows } = await db!.query(`SELECT count(*)::int AS n FROM checkout.orders WHERE id = ANY($1) AND status = 'PENDING_PAYMENT'`, [ids]);
    assert.equal(rows[0].n, 20, 'and no order was paid');

    compose('start', 'checkout-relay');
    const started = Date.now();
    for (const o of orders) await waitForOrderStatus(o.user.token, o.id, 'CONFIRMED', 20_000);
    console.log(`  [E4] 20 orders confirmed ${Date.now() - started} ms after the relay restarted`);
  } finally {
    compose('start', 'checkout-relay'); // never leave it stopped, even if the test failed
  }
  const l = (await ledger(store, product))!;
  assert.deepEqual({ available: l.available, reserved: l.reserved, sold: l.sold }, { available: 0, reserved: 0, sold: 20 });
  assert.deepEqual(ledgerProblems(l), []);
});

test('E5 a burst of 500 reserves: every stock event reaches Redpanda, in version order per product', { skip: NEEDS_DB }, async () => {
  const store = newId('e5'), product = newId('p');
  const key = `${store}:${product}`;
  const since = Date.now() - 1000;
  const users = await evalSetup(store, product, 100, 500);
  const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  printSummary('E5', run);
  assert.deepEqual(countStatuses(run.results), { 201: 100, 409: 400 });

  const start = Date.now();
  await waitFor('every inventory outbox row for the product is sent', async () =>
    (await outboxRows('inventory', 'key = $1 AND sent_at IS NULL', [key])).length === 0, 10_000);
  const drainMs = Date.now() - start;

  const rows = await outboxRows('inventory', 'key = $1', [key]);
  const messages = topicMessages('inventory.events', since).filter((m) => m.key === key);
  const sentIds = new Set(messages.map((m) => m.value.event_id));
  const missing = rows.filter((r) => !sentIds.has(r.event_id));
  assert.equal(missing.length, 0, `${missing.length} outbox rows never reached Redpanda`);
  assert.equal(new Set(messages.map((m) => m.partition)).size, 1, 'one key, one partition');
  const versions = messages.map((m) => m.value.version);
  for (let i = 1; i < versions.length; i++) {
    assert.ok(versions[i] >= versions[i - 1], `version went back from ${versions[i - 1]} to ${versions[i]} at message ${i}`);
  }
  assert.ok(messages.every((m) => UUID.test(m.value.event_id)));
  console.log(`  [E5] ${rows.length} outbox rows, ${messages.length} messages (duplicates ${messages.length - sentIds.size}), drained ${drainMs} ms after the burst`);
});
