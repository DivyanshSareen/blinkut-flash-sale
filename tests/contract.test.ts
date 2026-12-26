// Contract tests: the shapes and status codes from CLAUDE.md and DESIGN.md.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { promisify } from 'node:util';
import {
  api, db, evalSetup, newId, reserve, signJwt, ledger, countByStatus, waitFor, NEEDS_DB,
} from './helpers.ts';

after(() => db?.end());

// C12 and C13 stop inventory, so they need the local stack and Docker.
const COMPOSE_DIR = new URL('..', import.meta.url);
function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', ...args], { cwd: COMPOSE_DIR, encoding: 'utf8' });
}
const composeAsync = promisify(execFile);

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

test('C1 GET /health returns 200', async () => {
  const res = await api('GET', '/health');
  assert.equal(res.status, 200, res.error);
});

test('C2 eval setup returns {users:[{id,token}]} with the number asked for', async () => {
  const res = await api('POST', '/api/eval/setup', {
    body: { store_id: newId('s'), product_id: newId('p'), stock: 10, users: 3 },
  });
  assert.equal(res.status, 200, res.error ?? JSON.stringify(res.body));
  assert.ok(Array.isArray(res.body.users));
  assert.equal(res.body.users.length, 3);
  for (const u of res.body.users) {
    assert.equal(typeof u.id, 'string');
    assert.equal(typeof u.token, 'string');
    assert.ok(u.token.length > 0);
  }
  assert.equal(new Set(res.body.users.map((u: any) => u.id)).size, 3, 'user ids must be distinct');
});

test('C3 eval setup rejects bad input with 400', async () => {
  const good = { store_id: newId('s'), product_id: newId('p'), stock: 5, users: 1 };
  const bad = [
    { ...good, stock: -1 },
    { ...good, stock: 1.5 },
    { ...good, stock: '5' },
    { ...good, users: -1 },
    { ...good, users: 'x' },
    { ...good, store_id: '' },
    { ...good, product_id: 42 },
  ];
  for (const body of bad) {
    const res = await api('POST', '/api/eval/setup', { body });
    assert.equal(res.status, 400, `expected 400 for ${JSON.stringify(body)}, got ${res.status}`);
  }
});

test('C3b eval setup accepts 100,000 users, and refuses more', async () => {
  const store = newId('s'), product = newId('p');
  const res = await api('POST', '/api/eval/setup', {
    body: { store_id: store, product_id: product, stock: 50_000, users: 100_000 },
  });
  const bytes = JSON.stringify(res.body).length;
  console.log(`  [C3b] 100,000 users: status ${res.status}, ${res.ms.toFixed(0)} ms, ${(bytes / 1e6).toFixed(1)} MB`);
  assert.equal(res.status, 200, JSON.stringify(res.body).slice(0, 200));
  assert.equal(res.body.users.length, 100_000);
  assert.equal(new Set(res.body.users.map((u: any) => u.id)).size, 100_000, 'user ids must be distinct');
  // The last token must work, not just exist.
  const last = res.body.users[99_999];
  assert.equal((await reserve(last.token, store, product, 1)).status, 201);

  const tooMany = await api('POST', '/api/eval/setup', {
    body: { store_id: store, product_id: product, stock: 5, users: 100_001 },
  });
  assert.equal(tooMany.status, 400);
});

test('C4 reserve returns 201 with a reservation_id', async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  const res = await reserve(user.token, store, product, 1);
  assert.equal(res.status, 201, JSON.stringify(res.body));
  assert.match(res.body.reservation_id, UUID);
});

test('C5 reserve without a valid token returns 401', async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  const body = { store_id: store, product_id: product, qty: 1 };

  const [h, p, s] = user.token.split('.');
  const otherSub = Buffer.from(JSON.stringify({ ...JSON.parse(Buffer.from(p, 'base64url').toString()), sub: crypto.randomUUID() })).toString('base64url');
  const tampered = `${h}.${otherSub}.${s}`;
  const wrongSecret = signJwt({ sub: crypto.randomUUID(), exp: Math.floor(Date.now() / 1000) + 3600 }, 'not-the-secret');
  const algNone = signJwt({ sub: crypto.randomUUID(), exp: Math.floor(Date.now() / 1000) + 3600 }, 'x', { alg: 'none', typ: 'JWT' })
    .split('.').slice(0, 2).join('.') + '.';

  const cases: Array<[string, Record<string, string>]> = [
    ['no header', {}],
    ['not bearer', { authorization: `Basic ${user.token}` }],
    ['garbage', { authorization: 'Bearer not-a-token' }],
    ['tampered payload', { authorization: `Bearer ${tampered}` }],
    ['wrong secret', { authorization: `Bearer ${wrongSecret}` }],
    ['alg none', { authorization: `Bearer ${algNone}` }],
  ];
  for (const [name, headers] of cases) {
    const res = await api('POST', '/api/cart/reserve', { body, headers });
    assert.equal(res.status, 401, `${name}: expected 401, got ${res.status}`);
  }
});

test('C6 reserve with a bad qty returns 400 and leaves stock unchanged', async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const badQtys: unknown[] = [0, -1, 1.5, '2', 11, null, true, [1]];
  for (const qty of badQtys) {
    const res = await reserve(user.token, store, product, qty);
    assert.equal(res.status, 400, `qty ${JSON.stringify(qty)}: expected 400, got ${res.status}`);
  }
  const noQty = await api('POST', '/api/cart/reserve', { token: user.token, body: { store_id: store, product_id: product } });
  assert.equal(noQty.status, 400, 'missing qty');
  const noStore = await api('POST', '/api/cart/reserve', { token: user.token, body: { product_id: product, qty: 1 } });
  assert.equal(noStore.status, 400, 'missing store_id');

  // Stock is still exactly 1: one reserve succeeds, the next is sold out.
  assert.equal((await reserve(user.token, store, product, 1)).status, 201);
  assert.equal((await reserve(user.token, store, product, 1)).status, 409);

  if (db) {
    const l = await ledger(store, product);
    assert.deepEqual(
      { available: l!.available, reserved: l!.reserved, sold: l!.sold, seeded: l!.seeded },
      { available: 0, reserved: 1, sold: 0, seeded: 1 },
    );
  }
});

test('C7 reserve returns 409 for a sold-out or unknown product', async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 0, 1);
  assert.equal((await reserve(user.token, store, product, 1)).status, 409, 'stock 0');
  assert.equal((await reserve(user.token, store, newId('nope'), 1)).status, 409, 'unknown product');
});

test('C8 eval setup again resets stock and releases old holds', async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 3, 1);
  for (let i = 0; i < 3; i++) assert.equal((await reserve(user.token, store, product, 1)).status, 201);
  assert.equal((await reserve(user.token, store, product, 1)).status, 409);

  const versionBefore = db ? (await ledger(store, product))!.version : 0;
  await evalSetup(store, product, 5, 0);
  for (let i = 0; i < 5; i++) assert.equal((await reserve(user.token, store, product, 1)).status, 201, `reserve ${i + 1} of 5`);
  assert.equal((await reserve(user.token, store, product, 1)).status, 409);

  if (db) {
    assert.deepEqual(await countByStatus(store, product), { RELEASED: 3, HELD: 5 });
    const l = await ledger(store, product);
    assert.ok(l!.version > versionBefore, `version must go up, never reset: ${versionBefore} -> ${l!.version}`);
    assert.deepEqual(
      { available: l!.available, reserved: l!.reserved, sold: l!.sold, seeded: l!.seeded },
      { available: 0, reserved: 5, sold: 0, seeded: 5 },
    );
  }
});

test('C9 eval setup defaults price to 9900 paise and keeps an existing name and price', { skip: NEEDS_DB }, async () => {
  const store = newId('s'), product = newId('p');
  await evalSetup(store, product, 5, 0);
  let { rows } = await db!.query(
    'SELECT name, price FROM inventory.products WHERE store_id = $1 AND product_id = $2', [store, product]);
  assert.deepEqual(rows[0], { name: product, price: 9900 });

  await db!.query(
    `UPDATE inventory.products SET name = 'Mango crate', price = 12345 WHERE store_id = $1 AND product_id = $2`,
    [store, product]);
  await evalSetup(store, product, 7, 0);
  ({ rows } = await db!.query(
    'SELECT name, price FROM inventory.products WHERE store_id = $1 AND product_id = $2', [store, product]));
  assert.deepEqual(rows[0], { name: 'Mango crate', price: 12345 });
});

test('C10 eval setup and reserve write their events to the outbox', { skip: NEEDS_DB }, async () => {
  const store = newId('s'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  assert.equal((await reserve(user.token, store, product, 2)).status, 201);

  const { rows } = await db!.query(
    `SELECT topic, key, type, version::int AS version, data FROM inventory.outbox
      WHERE key = $1 ORDER BY id`, [`${store}:${product}`]);
  assert.deepEqual(rows.map((r) => r.type), ['product.upserted', 'stock.changed', 'stock.changed']);
  assert.ok(rows.every((r) => r.topic === 'inventory.events'));
  assert.deepEqual(rows[0].data, { store_id: store, product_id: product, name: product, price: 9900 });
  assert.deepEqual(rows[1].data, { store_id: store, product_id: product, available: 5, reason: 'eval_setup' });
  assert.deepEqual(rows[2].data, { store_id: store, product_id: product, available: 3, reason: 'reserved' });
  assert.ok(rows[2].version > rows[1].version, 'stock version goes up on reserve');
});

test('C11 /internal routes are blocked at the gateway', async () => {
  for (const [method, path] of [['GET', '/internal/health'], ['POST', '/internal/reservations/x/confirm']]) {
    const res = await api(method, path, method === 'POST' ? { body: {} } : {});
    assert.equal(res.status, 403, `${method} ${path}: expected 403, got ${res.status}`);
  }
});

test('C12 reserve while inventory is down: the gateway waits, then answers 503 with Retry-After', async () => {
  const store = newId('c12'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  compose('stop', 'inventory');
  let res;
  try {
    res = await reserve(user.token, store, product, 1);
  } finally {
    compose('start', 'inventory'); // keeps however many copies were running
    await waitFor('inventory healthy again', async () => (await api('GET', '/health')).status === 200, 30_000);
  }
  console.log(`  [C12] ${res.status} after ${Math.round(res.ms)} ms, Retry-After ${res.headers?.get('retry-after')}`);
  assert.equal(res.status, 503);
  assert.ok(Number(res.headers!.get('retry-after')) >= 1, 'Retry-After tells the client when to try again');
  assert.equal(res.body.error, 'service_unavailable', 'JSON like every other error');
  assert.ok(res.ms >= 9000, `it waited for a replica before giving up (${Math.round(res.ms)} ms)`);
});

test('C13 reserve during an inventory restart: the gateway waits for it and the reserve goes through', { skip: NEEDS_DB }, async () => {
  const store = newId('c13'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  compose('stop', 'inventory');
  const pending = reserve(user.token, store, product, 1); // sent while no replica is up
  const restarted = Date.now();
  await composeAsync('docker', ['compose', 'start', 'inventory'], { cwd: COMPOSE_DIR });
  const res = await pending;
  console.log(`  [C13] ${res.status} after ${Math.round(res.ms)} ms; compose start took ${Date.now() - restarted} ms`);
  assert.equal(res.status, 201, JSON.stringify(res.body));
  assert.ok(res.body.reservation_id);
  const l = (await ledger(store, product))!;
  assert.equal(l.available, 4, 'exactly one unit taken');
  assert.equal(l.held, 1, 'and held once');
});
