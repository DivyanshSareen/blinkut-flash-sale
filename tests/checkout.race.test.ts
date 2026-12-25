// Checkout race tests: duplicate checkouts, duplicate webhooks, webhooks racing the
// expiry sweeper, a crash mid-saga and the recovery loop. Each one proves its race
// happened, so it cannot pass on nothing.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import {
  db, evalSetup, newId, reserve, checkout, getOrder, sendWebhook, paymentEvent, waitForOrderStatus,
  newOrder, storm, stormInWaves, countStatuses, printSummary, ledger, ledgerProblems, waitFor, sleep,
  NEEDS_DB,
} from './helpers.ts';

after(() => db?.end());

async function ordersFor(reservationId: string): Promise<any[]> {
  const { rows } = await db!.query('SELECT id, status FROM checkout.orders WHERE reservation_id = $1', [reservationId]);
  return rows;
}

async function outboxCount(type: string, orderId: string): Promise<number> {
  const { rows } = await db!.query(
    `SELECT count(*)::int AS n FROM checkout.outbox WHERE type = $1 AND data->>'order_id' = $2`, [type, orderId]);
  return rows[0].n;
}

test('X1 the same checkout sent 20 times at once: one order, one payment request', async () => {
  const store = newId('x1'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  const key = randomUUID();

  const run = await storm(Array.from({ length: 20 }, () => () => checkout(user.token, r.body.reservation_id, key)));
  printSummary('X1', run);
  const bad = run.results.filter((x) => x.status !== 201 && x.status !== 409);
  assert.equal(bad.length, 0, `only 201 or 409 expected: ${JSON.stringify(countStatuses(run.results))}`);
  const created = run.results.filter((x) => x.status === 201);
  assert.ok(created.length >= 1, 'at least one request gets the order');
  assert.equal(new Set(created.map((x) => x.body.id)).size, 1, 'every 201 carries the same order');

  // Once the dust settles, the same key returns that order.
  const replay = await checkout(user.token, r.body.reservation_id, key);
  assert.equal(replay.status, 201);
  assert.equal(replay.body.id, created[0].body.id);

  if (db) {
    assert.equal((await ordersFor(r.body.reservation_id)).length, 1, 'one order');
    assert.equal(await outboxCount('payment.requested', created[0].body.id), 1, 'one payment request');
  }
});

test('X2 twenty different keys for one reservation: one order, and every key gets it back', async () => {
  const store = newId('x2'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  const keys = Array.from({ length: 20 }, () => randomUUID());

  const run = await storm(keys.map((k) => () => checkout(user.token, r.body.reservation_id, k)));
  printSummary('X2', run);
  const bad = run.results.filter((x) => x.status !== 201 && x.status !== 409);
  assert.equal(bad.length, 0, `only 201 or 409 expected: ${JSON.stringify(countStatuses(run.results))}`);
  const ids = new Set(run.results.filter((x) => x.status === 201).map((x) => x.body.id));
  assert.equal(ids.size, 1, 'every 201 carries the same order');
  const orderId = [...ids][0];

  // A key that lost the race is not stuck on 409: retrying it returns the order.
  for (let i = 0; i < keys.length; i++) {
    if (run.results[i].status === 409) {
      const retry = await checkout(user.token, r.body.reservation_id, keys[i]);
      assert.equal(retry.status, 201, `retry of key ${i}: ${JSON.stringify(retry.body)}`);
      assert.equal(retry.body.id, orderId);
    }
  }
  if (db) {
    assert.equal((await ordersFor(r.body.reservation_id)).length, 1);
    assert.equal(await outboxCount('payment.requested', orderId), 1);
  }
});

test('X3 the same success webhook sent 10 times at once: one confirm, all 200', async () => {
  const { store, product, user, order } = await newOrder('x3');
  const raw = JSON.stringify(paymentEvent(order.id));
  const run = await storm(Array.from({ length: 10 }, () => () => sendWebhook(undefined, { raw })));
  printSummary('X3', run);
  assert.deepEqual(countStatuses(run.results), { 200: 10 });
  await waitForOrderStatus(user.token, order.id, 'CONFIRMED');

  if (db) {
    assert.equal(await outboxCount('order.confirmed', order.id), 1, 'one order.confirmed event');
    const l = (await ledger(store, product))!;
    assert.equal(l.sold, 1, 'sold once, not ten times');
    assert.deepEqual(ledgerProblems(l), []);
  }
});

test('X4 a success webhook after cancellation refunds; it never confirms', async () => {
  const { store, product, user, order } = await newOrder('x4');
  assert.equal((await sendWebhook(paymentEvent(order.id, 'payment.failed'))).status, 200);
  await waitForOrderStatus(user.token, order.id, 'CANCELLED');

  assert.equal((await sendWebhook(paymentEvent(order.id, 'payment.succeeded'))).status, 200);
  await waitForOrderStatus(user.token, order.id, 'REFUNDED');
  await sleep(300);
  assert.equal((await getOrder(user.token, order.id)).body.status, 'REFUNDED', 'and it stays REFUNDED');

  if (db) {
    assert.equal(await outboxCount('payment.refund_requested', order.id), 1, 'one refund request');
    assert.equal(await outboxCount('order.confirmed', order.id), 0, 'never confirmed');
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved, sold: l.sold }, { available: 1, reserved: 0, sold: 0 }, 'stock unchanged by the refund');
  }
});

test('X5 confirm racing expiry on 100 orders: each ends in one state, and the books balance', { skip: NEEDS_DB }, async () => {
  const store = newId('x5'), product = newId('p');
  const users = await evalSetup(store, product, 100, 100);
  const orders: { user: typeof users[0]; reservationId: string; orderId: string }[] = [];
  for (const u of users) {
    const r = await reserve(u.token, store, product, 1);
    const c = await checkout(u.token, r.body.reservation_id);
    assert.equal(c.status, 201);
    orders.push({ user: u, reservationId: r.body.reservation_id, orderId: c.body.id });
  }

  // The first 10 are paid before anything expires: they must confirm.
  for (const o of orders.slice(0, 10)) assert.equal((await sendWebhook(paymentEvent(o.orderId))).status, 200);

  // Then every remaining hold is made overdue, and the other 90 webhooks arrive in
  // waves over ~2.7 s. The sweeper ticks once a second, so some webhooks land before
  // a tick (confirm wins) and some after (expiry wins, the payment is refunded).
  await db!.query(
    `UPDATE inventory.reservations SET expires_at = now() - interval '1 second'
      WHERE store_id = $1 AND product_id = $2 AND status = 'PAYING'`, [store, product]);
  const rest = orders.slice(10);
  const run = await stormInWaves(rest.map((o) => () => sendWebhook(paymentEvent(o.orderId))), 10, 300);
  printSummary('X5 webhooks', run);
  assert.deepEqual(countStatuses(run.results), { 200: 90 });

  // Let checkout and the sweeper settle, then check every order against its reservation.
  await waitFor('every order finished', async () => {
    const { rows } = await db!.query(
      `SELECT count(*)::int AS n FROM checkout.orders o JOIN inventory.reservations r ON r.id = o.reservation_id
        WHERE r.store_id = $1 AND r.product_id = $2 AND o.status NOT IN ('CONFIRMED', 'REFUNDED')`, [store, product]);
    return rows[0].n === 0;
  }, 10_000);

  const { rows } = await db!.query(
    `SELECT o.status AS order_status, r.status AS reservation_status, count(*)::int AS n
       FROM checkout.orders o JOIN inventory.reservations r ON r.id = o.reservation_id
      WHERE r.store_id = $1 AND r.product_id = $2
      GROUP BY 1, 2 ORDER BY 1, 2`, [store, product]);
  console.log(`  [X5] order/reservation outcomes: ${JSON.stringify(rows)}`);
  for (const row of rows) {
    const consistent = (row.order_status === 'CONFIRMED' && row.reservation_status === 'CONFIRMED')
      || (row.order_status === 'REFUNDED' && row.reservation_status === 'EXPIRED');
    assert.ok(consistent, `order ${row.order_status} with reservation ${row.reservation_status} (${row.n} times)`);
  }
  const confirmed = rows.find((r) => r.order_status === 'CONFIRMED')?.n ?? 0;
  const refunded = rows.find((r) => r.order_status === 'REFUNDED')?.n ?? 0;
  assert.equal(confirmed + refunded, 100);
  assert.ok(confirmed >= 10, 'the 10 paid before expiry confirmed');
  assert.ok(refunded >= 1, 'proof of the race: at least one payment lost to expiry and was refunded');

  const l = (await ledger(store, product))!;
  assert.deepEqual(
    { available: l.available, reserved: l.reserved, sold: l.sold },
    { available: 100 - confirmed, reserved: 0, sold: confirmed },
  );
  assert.deepEqual(ledgerProblems(l), []);
});

test('X6 checkout dies between step 2 and step 3: the retry resumes with the same order, never a permanent 409', { skip: NEEDS_DB }, async () => {
  const store = newId('x6'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  const key = randomUUID();
  const orderId = randomUUID();

  // The state a crash right after step 2 leaves behind: the key is claimed with an
  // order id, inventory moved the hold to PAYING for that order, but no order row exists.
  // The request hash is sha256 of the reservation id (the only field in the body).
  const hash = createHash('sha256').update(r.body.reservation_id).digest('hex');
  await db!.query(
    `INSERT INTO checkout.idempotency_keys (user_id, key, request_hash, order_id, locked_until)
     VALUES ($1, $2, $3, $4, now() + interval '30 seconds')`, [user.id, key, hash, orderId]);
  await db!.query(
    `UPDATE inventory.reservations SET status = 'PAYING', order_id = $2, expires_at = now() + interval '180 seconds'
      WHERE id = $1`, [r.body.reservation_id, orderId]);

  // While the 30 s lock holds, a retry is told the first request is still running.
  const early = await checkout(user.token, r.body.reservation_id, key);
  assert.equal(early.status, 409, JSON.stringify(early.body));

  // Once the lock has lapsed, the retry finishes the job with the same order id.
  await db!.query(`UPDATE checkout.idempotency_keys SET locked_until = now() - interval '1 second' WHERE user_id = $1 AND key = $2`, [user.id, key]);
  const late = await checkout(user.token, r.body.reservation_id, key);
  assert.equal(late.status, 201, JSON.stringify(late.body));
  assert.equal(late.body.id, orderId, 'resumed with the order id from before the crash');
  assert.equal((await ordersFor(r.body.reservation_id)).length, 1);
  assert.equal(await outboxCount('payment.requested', orderId), 1);
});

test('X7 recovery loop: no webhook for 120 s cancels the order and returns the stock', { skip: NEEDS_DB }, async () => {
  const { store, product, user, reservationId, order } = await newOrder('x7');
  await db!.query(`UPDATE checkout.orders SET created_at = now() - interval '121 seconds' WHERE id = $1`, [order.id]);
  await waitForOrderStatus(user.token, order.id, 'CANCELLED', 6000);
  await waitFor('stock released', async () => (await ledger(store, product))!.available === 1, 6000);

  const { rows } = await db!.query('SELECT status FROM inventory.reservations WHERE id = $1', [reservationId]);
  assert.equal(rows[0].status, 'RELEASED');
  const { rows: ev } = await db!.query(
    `SELECT data FROM checkout.outbox WHERE type = 'order.cancelled' AND data->>'order_id' = $1`, [order.id]);
  assert.equal(ev.length, 1);
  assert.equal(ev[0].data.reason, 'payment_timeout');
  assert.deepEqual(ledgerProblems((await ledger(store, product))!), []);
});
