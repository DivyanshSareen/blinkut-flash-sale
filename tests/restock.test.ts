// Restock suggestion tests (bonus): the restock worker turns paid orders into a sales rate
// per product, and suggests how many units to order so stock lasts another 60 minutes.
// It reads events only. S1, S3 and S4 also run against the live link; the rest need the
// local database and Docker.
//
// With the defaults (15-minute window, 60 minutes of cover):
//   per_minute    = units sold in the last 15 minutes / 15
//   minutes_left  = available / per_minute            (null when nothing has sold)
//   suggested_qty = ceil(per_minute * 60) - available  (never below 0)

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import {
  api, db, evalSetup, newId, reserve, checkout, waitForOrderStatus, waitFor, NEEDS_DB, type Result, type User,
} from './helpers.ts';

after(() => db?.end());

function restock(storeId: string): Promise<Result> {
  return api('GET', `/api/stores/${encodeURIComponent(storeId)}/restock`);
}

// Waits until the suggestions for this store pass the check (events are asynchronous).
async function waitForRestock(storeId: string, what: string, check: (rows: any[]) => boolean, timeoutMs = 8000): Promise<any[]> {
  let last: any;
  await waitFor(what, async () => {
    const res = await restock(storeId);
    last = res.status === 200 ? res.body : { status: res.status, body: res.body };
    return res.status === 200 && Array.isArray(res.body) && check(res.body);
  }, timeoutMs).catch((err) => { throw new Error(`${err.message}; last: ${JSON.stringify(last)}`); });
  return last;
}

const row = (rows: any[], productId: string) => rows.find((r) => r.product_id === productId);

// Reserve, check out and let the payment mock pay: a real sale, ending in order.confirmed.
async function buy(user: User, store: string, product: string, qty: number): Promise<string> {
  const r = await reserve(user.token, store, product, qty);
  assert.equal(r.status, 201, JSON.stringify(r.body));
  const c = await checkout(user.token, r.body.reservation_id);
  assert.equal(c.status, 201, JSON.stringify(c.body));
  await waitForOrderStatus(user.token, c.body.id, 'CONFIRMED');
  return c.body.id;
}

// Marks a sent outbox row as unsent, as a relay crash between "send" and "mark sent" would:
// the relay sends it again, with the same event id.
async function resend(schema: 'inventory' | 'checkout', outboxId: string): Promise<void> {
  await db!.query(`UPDATE ${schema}.outbox SET sent_at = NULL WHERE id = $1`, [outboxId]);
  await waitFor('the relay sends the row again', async () => {
    const { rows } = await db!.query(`SELECT sent_at FROM ${schema}.outbox WHERE id = $1`, [outboxId]);
    return rows[0].sent_at !== null;
  });
}

// Writes a hand-made order.confirmed event straight to Redpanda, with any occurred_at.
function produceOrderConfirmed(store: string, product: string, qty: number, occurredAt: Date): void {
  const key = `${store}:${product}`;
  const event = {
    event_id: randomUUID(), type: 'order.confirmed', schema_version: 1, occurred_at: occurredAt.toISOString(),
    correlation_id: null, key, version: null,
    data: { order_id: randomUUID(), user_id: 'restock-test', store_id: store, product_id: product, qty },
  };
  execFileSync('docker', ['compose', 'exec', '-T', 'redpanda', 'rpk', 'topic', 'produce', 'orders.events', '-k', key],
    { cwd: new URL('..', import.meta.url), input: JSON.stringify(event) + '\n', encoding: 'utf8' });
}

test('S1 paid orders give a sales rate, minutes left and a suggestion; S3 a product with no sales gets none', async () => {
  const store = newId('s1'), a = newId('pa'), b = newId('pb');
  const users = await evalSetup(store, a, 30, 4);
  await evalSetup(store, b, 4, 0);
  for (const u of users) await buy(u, store, a, 5); // 20 sold, 10 left

  const rows = await waitForRestock(store, '20 units of a sold, 10 left', (rs) => row(rs, a)?.sold_in_window === 20 && row(rs, a)?.available === 10);
  // 20 sold in 15 minutes = 1.33 a minute. 10 left lasts 7.5 minutes. 60 minutes need 80: order 70.
  assert.deepEqual(row(rows, a), {
    store_id: store, product_id: a, available: 10, sold_in_window: 20, per_minute: 1.33, minutes_left: 7.5, suggested_qty: 70,
  });
  // S3: nothing sold, so no rate, no end in sight, nothing to order.
  assert.deepEqual(row(rows, b), {
    store_id: store, product_id: b, available: 4, sold_in_window: 0, per_minute: 0, minutes_left: null, suggested_qty: 0,
  });
  assert.deepEqual(rows.map((r) => r.product_id), [a, b], 'the product that runs out first comes first');
});

test('S2 an order.confirmed delivered twice counts once', { skip: NEEDS_DB }, async () => {
  const store = newId('s2'), product = newId('p');
  const [u1, u2] = await evalSetup(store, product, 10, 2);
  const first = await buy(u1, store, product, 2);
  await waitForRestock(store, 'the first sale counted', (rs) => row(rs, product)?.sold_in_window === 2);

  const { rows: [sent] } = await db!.query(
    `SELECT id FROM checkout.outbox WHERE type = 'order.confirmed' AND data->>'order_id' = $1`, [first]);
  await resend('checkout', sent.id);
  // A newer sale on the same product: same key, same partition, so the repeat is read first.
  await buy(u2, store, product, 3);
  const rows = await waitForRestock(store, 'the second sale counted', (rs) => row(rs, product)?.sold_in_window !== 2);
  assert.equal(row(rows, product).sold_in_window, 5, '2 + 3, with the repeated 2 skipped');
});

test('S4 an unknown store returns 200 and an empty list', async () => {
  const res = await restock(newId('nostore'));
  assert.equal(res.status, 200);
  assert.deepEqual(res.body, []);
});

test('S5 an old stock event delivered again does not overwrite newer stock', { skip: NEEDS_DB }, async () => {
  const store = newId('s5'), product = newId('p');
  const [u1, u2] = await evalSetup(store, product, 3, 2);
  assert.equal((await reserve(u1.token, store, product, 1)).status, 201);
  await waitForRestock(store, 'available 2', (rs) => row(rs, product)?.available === 2);

  // The eval setup event said available=3 at an older version. Deliver it again.
  const { rows: [old] } = await db!.query(
    `SELECT id FROM inventory.outbox WHERE key = $1 AND type = 'stock.changed' AND data->>'reason' = 'eval_setup'`,
    [`${store}:${product}`]);
  await resend('inventory', old.id);
  // A newer event on the same key comes after it, so once it shows, the old one was read.
  assert.equal((await reserve(u2.token, store, product, 1)).status, 201);
  const rows = await waitForRestock(store, 'the newer reserve shows', (rs) => row(rs, product)?.available !== 2);
  assert.equal(row(rows, product).available, 1, 'not the stale 3');
});

test('S6 a sale older than the 15-minute window is kept but not counted', { skip: NEEDS_DB }, async () => {
  const store = newId('s6'), product = newId('p');
  await evalSetup(store, product, 50, 0);
  await waitForRestock(store, 'the product is known', (rs) => row(rs, product)?.available === 50);

  produceOrderConfirmed(store, product, 7, new Date(Date.now() - 20 * 60_000));
  produceOrderConfirmed(store, product, 1, new Date());
  const rows = await waitForRestock(store, 'the recent sale counted', (rs) => row(rs, product)?.sold_in_window > 0);
  assert.equal(row(rows, product).sold_in_window, 1, 'the sale from 20 minutes ago is outside the window');

  // It was recorded, in the minute it happened, not dropped.
  const { rows: minutes } = await db!.query(
    `SELECT qty FROM workers.sales_by_minute WHERE store_id = $1 AND product_id = $2 ORDER BY minute`, [store, product]);
  assert.deepEqual(minutes.map((m) => m.qty), [7, 1]);
});
