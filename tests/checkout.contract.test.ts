// Checkout contract tests: POST /api/checkout, POST /api/payments/webhook and
// GET /api/orders/:id, from CLAUDE.md and DESIGN.md.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import {
  api, db, evalSetup, newId, reserve, checkout, getOrder, sendWebhook, paymentEvent, signatureHeader,
  waitForOrderStatus, newOrder, nopayStore, ledger, ledgerProblems, UUID, NEEDS_DB,
} from './helpers.ts';

after(() => db?.end());

async function reservationStatus(id: string): Promise<string> {
  const { rows } = await db!.query('SELECT status FROM inventory.reservations WHERE id = $1', [id]);
  return rows[0]?.status;
}

test('K1 checkout returns the order; a signed success webhook makes it CONFIRMED', async () => {
  const { store, product, user, reservationId, order } = await newOrder('k1');
  assert.match(order.id, UUID);
  assert.equal(order.status, 'PENDING_PAYMENT');
  assert.equal(order.reservation_id, reservationId);

  const fetched = await getOrder(user.token, order.id);
  assert.equal(fetched.status, 200);
  assert.equal(fetched.body.status, 'PENDING_PAYMENT');

  const hook = await sendWebhook(paymentEvent(order.id));
  assert.equal(hook.status, 200, JSON.stringify(hook.body));
  await waitForOrderStatus(user.token, order.id, 'CONFIRMED');

  if (db) {
    assert.equal(await reservationStatus(reservationId), 'CONFIRMED');
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved, sold: l.sold }, { available: 0, reserved: 0, sold: 1 });
    assert.deepEqual(ledgerProblems(l), []);
  }
});

test('K2 checkout input: 401 without token, 400 without Idempotency-Key or with a bad reservation_id', async () => {
  const store = nopayStore('k2'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);

  const noToken = await api('POST', '/api/checkout', {
    headers: { 'idempotency-key': randomUUID() }, body: { reservation_id: r.body.reservation_id },
  });
  assert.equal(noToken.status, 401, 'no token');
  assert.equal((await checkout(user.token, r.body.reservation_id, null)).status, 400, 'no Idempotency-Key');
  for (const bad of ['not-a-uuid', 42, null, undefined]) {
    const res = await checkout(user.token, bad, randomUUID(), { reservation_id: bad });
    assert.equal(res.status, 400, `reservation_id ${JSON.stringify(bad)}`);
  }
  // None of that touched the hold: a real checkout still works.
  assert.equal((await checkout(user.token, r.body.reservation_id)).status, 201);
});

test('K3 GET /api/orders/:id: 404 for another user, unknown id or bad id; 401 without token', async () => {
  const { order } = await newOrder('k3');
  const [stranger] = await evalSetup(nopayStore('k3x'), newId('p'), 0, 1);
  assert.equal((await getOrder(stranger.token, order.id)).status, 404, 'another user');
  assert.equal((await getOrder(stranger.token, randomUUID())).status, 404, 'unknown id');
  assert.equal((await getOrder(stranger.token, 'nope')).status, 404, 'not a uuid');
  assert.equal((await api('GET', `/api/orders/${order.id}`)).status, 401, 'no token');
});

test('K4 checkout of another user\'s reservation returns 409 and makes no order', async () => {
  const store = nopayStore('k4'), product = newId('p');
  const [owner, thief] = await evalSetup(store, product, 1, 2);
  const r = await reserve(owner.token, store, product, 1);
  const res = await checkout(thief.token, r.body.reservation_id);
  assert.equal(res.status, 409, JSON.stringify(res.body));
  if (db) {
    const { rows } = await db.query('SELECT count(*)::int AS n FROM checkout.orders WHERE reservation_id = $1', [r.body.reservation_id]);
    assert.equal(rows[0].n, 0);
    assert.equal(await reservationStatus(r.body.reservation_id), 'HELD', 'the owner\'s hold is untouched');
  }
  // The owner can still check out.
  assert.equal((await checkout(owner.token, r.body.reservation_id)).status, 201);
});

test('K5 checkout of an expired reservation returns 409 and makes no order', { skip: NEEDS_DB }, async () => {
  const store = nopayStore('k5'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  await db!.query(`UPDATE inventory.reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, [r.body.reservation_id]);
  const res = await checkout(user.token, r.body.reservation_id);
  assert.equal(res.status, 409, JSON.stringify(res.body));
  const { rows } = await db!.query('SELECT count(*)::int AS n FROM checkout.orders WHERE reservation_id = $1', [r.body.reservation_id]);
  assert.equal(rows[0].n, 0);
});

test('K6 the same Idempotency-Key returns the stored order; with a different body it returns 422', async () => {
  const store = nopayStore('k6'), product = newId('p');
  const [user] = await evalSetup(store, product, 2, 1);
  const r1 = await reserve(user.token, store, product, 1);
  const r2 = await reserve(user.token, store, product, 1);
  const key = randomUUID();

  const first = await checkout(user.token, r1.body.reservation_id, key);
  assert.equal(first.status, 201);
  const again = await checkout(user.token, r1.body.reservation_id, key);
  assert.equal(again.status, 201);
  assert.deepEqual(again.body, first.body, 'the replay is the stored response');

  const otherBody = await checkout(user.token, r2.body.reservation_id, key);
  assert.equal(otherBody.status, 422, JSON.stringify(otherBody.body));
});

test('K7 webhook signature: missing, wrong secret, tampered body or stale timestamp all return 401', async () => {
  const { user, order } = await newOrder('k7');
  const event = paymentEvent(order.id);
  const raw = JSON.stringify(event);
  const now = Math.floor(Date.now() / 1000);

  const cases: Array<[string, Parameters<typeof sendWebhook>[1]]> = [
    ['no header', { raw, signature: null }],
    ['garbage header', { raw, signature: 'nonsense' }],
    ['wrong secret', { raw, secret: 'whsec_wrong' }],
    ['tampered body', { raw: raw.replace('payment.succeeded', 'payment.failed'), signature: signatureHeader(raw) }],
    ['6 minutes old', { raw, t: now - 360 }],
    ['6 minutes ahead', { raw, t: now + 360 }],
  ];
  for (const [name, opts] of cases) {
    const res = await sendWebhook(undefined, opts);
    assert.equal(res.status, 401, `${name}: expected 401, got ${res.status}`);
  }
  assert.equal((await getOrder(user.token, order.id)).body.status, 'PENDING_PAYMENT', 'rejected webhooks change nothing');
  assert.equal((await sendWebhook(undefined, { raw })).status, 200, 'the correctly signed one is accepted');
});

test('K8 a failure webhook cancels the order and returns the stock', async () => {
  const { store, product, user, reservationId, order } = await newOrder('k8');
  const hook = await sendWebhook(paymentEvent(order.id, 'payment.failed'));
  assert.equal(hook.status, 200, JSON.stringify(hook.body));
  await waitForOrderStatus(user.token, order.id, 'CANCELLED');

  if (db) {
    assert.equal(await reservationStatus(reservationId), 'RELEASED');
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved, sold: l.sold }, { available: 1, reserved: 0, sold: 0 });
    const { rows } = await db.query(
      `SELECT data FROM checkout.outbox WHERE type = 'order.cancelled' AND data->>'order_id' = $1`, [order.id]);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].data.reason, 'payment_failed');
  }
});

test('K9 the webhook parser accepts common field names and refuses unknown outcomes', async () => {
  // reservation_id instead of order_id, "id" instead of "event_id", "status" instead of "type".
  const a = await newOrder('k9a');
  const res1 = await sendWebhook({ id: randomUUID(), status: 'succeeded', reservation_id: a.reservationId, amount: 9900 });
  assert.equal(res1.status, 200, JSON.stringify(res1.body));
  await waitForOrderStatus(a.user.token, a.order.id, 'CONFIRMED');

  const b = await newOrder('k9b');
  const res2 = await sendWebhook({ event_id: randomUUID(), type: 'paid', order_id: b.order.id });
  assert.equal(res2.status, 200, JSON.stringify(res2.body));
  await waitForOrderStatus(b.user.token, b.order.id, 'CONFIRMED');

  const c = await newOrder('k9c');
  const res3 = await sendWebhook({ event_id: randomUUID(), type: 'payment.weird', order_id: c.order.id });
  assert.equal(res3.status, 400, 'unknown outcome');
  assert.equal((await getOrder(c.user.token, c.order.id)).body.status, 'PENDING_PAYMENT');

  const res4 = await sendWebhook({ event_id: randomUUID(), type: 'payment.succeeded', order_id: randomUUID() });
  assert.equal(res4.status, 404, 'unknown order');
});

test('K10 checkout writes one payment.requested event with the amount', { skip: NEEDS_DB }, async () => {
  const { order } = await newOrder('k10');
  const { rows } = await db!.query(
    `SELECT topic, data FROM checkout.outbox WHERE type = 'payment.requested' AND data->>'order_id' = $1`, [order.id]);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].topic, 'payments.commands');
  assert.deepEqual(rows[0].data, { order_id: order.id, amount: 9900, store_id: order.store_id });
});

test('K11 a success webhook with the wrong amount is refused and changes nothing; no amount is accepted', async () => {
  const { user, order } = await newOrder('k11');
  for (const amount of [1, 99, 9901]) {
    const res = await sendWebhook({ ...paymentEvent(order.id), amount });
    assert.equal(res.status, 400, `amount ${amount}: expected 400, got ${res.status}`);
    assert.equal(res.body.error, 'amount_mismatch');
  }
  assert.equal((await getOrder(user.token, order.id)).body.status, 'PENDING_PAYMENT', 'a wrong amount never marks the order paid');

  // The right amount still works afterwards: a refused event is not recorded as seen.
  const ok = await sendWebhook(paymentEvent(order.id));
  assert.equal(ok.status, 200, JSON.stringify(ok.body));
  await waitForOrderStatus(user.token, order.id, 'CONFIRMED');

  // Without an amount field the provider's signed success is trusted.
  const b = await newOrder('k11b');
  const { amount: _omit, ...noAmount } = paymentEvent(b.order.id);
  assert.equal((await sendWebhook(noAmount)).status, 200);
  await waitForOrderStatus(b.user.token, b.order.id, 'CONFIRMED');
});

// Caddy blocks /internal from outside (C11). This checks the second lock: inventory itself
// refuses a caller without the right X-Service-Token. It runs inside the checkout container,
// on the private network, using that container's own SERVICE_TOKEN (never printed).
test('K12 inventory /internal routes refuse a missing or wrong service token', { skip: NEEDS_DB }, async () => {
  const script = `
    const t = process.env.SERVICE_TOKEN;
    const cases = {
      none: {},
      wrong: { 'x-service-token': 'wrong' },
      sameLength: { 'x-service-token': 'x'.repeat(t.length) },
      right: { 'x-service-token': t },
    };
    Promise.all(Object.entries(cases).map(async ([name, h]) => {
      const res = await fetch('http://inventory:3000/internal/reservations/' + crypto.randomUUID() + '/confirm', {
        method: 'POST', headers: { 'content-type': 'application/json', ...h },
        body: JSON.stringify({ order_id: crypto.randomUUID() }),
      });
      return [name, res.status];
    })).then((r) => console.log(JSON.stringify(Object.fromEntries(r))));`;
  const out = execFileSync('docker', ['compose', 'exec', '-T', 'checkout', 'node', '-e', script],
    { cwd: new URL('..', import.meta.url), encoding: 'utf8' });
  const statuses = JSON.parse(out.trim().split('\n').pop()!);
  assert.deepEqual(statuses, { none: 401, wrong: 401, sameLength: 401, right: 404 },
    'the right token gets past the check (404: no such reservation), every other gets 401');
});
