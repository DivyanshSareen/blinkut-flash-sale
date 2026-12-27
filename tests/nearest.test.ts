// Fulfil from the nearest store that has stock (bonus). POST /api/cart/reserve-nearest
// finds stores near the buyer (Redis geo index, Postgres if Redis is down), then reserves
// at the nearest one that has stock, using the same one-statement reserve as
// /api/cart/reserve. Postgres still decides every unit, so nothing can oversell.
// F1-F3 and F5 also run against the live link; F4 checks the ledger, so it needs the database;
// F6 deletes the Redis index and restarts inventory, so it needs the local stack and Docker.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  api, db, evalSetup, newId, storm, countStatuses, printSummary, ledger, ledgerProblems, waitFor, NEEDS_DB, type User,
} from './helpers.ts';

after(() => db?.end());

// Each test works in its own random spot on the map, so stores from other runs are never near.
function randomSpot() {
  return { lat: Math.round((Math.random() * 100 - 50) * 1e5) / 1e5, lng: Math.round((Math.random() * 300 - 150) * 1e5) / 1e5 };
}
// 0.01 degrees of latitude is about 1.11 km.
const north = (p: { lat: number; lng: number }, km: number) => ({ lat: p.lat + km / 111.2, lng: p.lng });

async function placeStore(store: string, at: { lat: number; lng: number }) {
  const res = await api('POST', '/api/eval/store-location', { body: { store_id: store, ...at } });
  assert.equal(res.status, 200, JSON.stringify(res.body));
}

function reserveNearest(user: User, product: string, at: { lat: number; lng: number }, qty: unknown = 1) {
  return api('POST', '/api/cart/reserve-nearest', { token: user.token, body: { product_id: product, qty, ...at } });
}

// Three stores selling one product: A here, B 2 km away, C 25 km away (outside the 10 km radius).
async function threeStores(prefix: string, stock: { a: number; b: number; c: number }, users: number) {
  const here = randomSpot();
  const product = newId('p');
  const a = newId(`${prefix}a`), b = newId(`${prefix}b`), c = newId(`${prefix}c`);
  const buyers = await evalSetup(a, product, stock.a, users);
  await evalSetup(b, product, stock.b, 0);
  await evalSetup(c, product, stock.c, 0);
  await placeStore(a, here);
  await placeStore(b, north(here, 2));
  await placeStore(c, north(here, 25));
  return { here, product, a, b, c, buyers };
}

test('F1 the nearest store with stock fulfils the order, and says how far it is', async () => {
  const { here, product, a, buyers } = await threeStores('f1', { a: 3, b: 3, c: 3 }, 1);
  const res = await reserveNearest(buyers[0], product, here);
  assert.equal(res.status, 201, JSON.stringify(res.body));
  assert.ok(res.body.reservation_id);
  assert.equal(res.body.store_id, a);
  assert.ok(res.body.distance_km >= 0 && res.body.distance_km < 0.1, `distance ${res.body.distance_km}`);
});

test('F2 when the nearest store is sold out, the next nearest fulfils it', async () => {
  const { here, product, b, buyers } = await threeStores('f2', { a: 0, b: 3, c: 3 }, 1);
  const res = await reserveNearest(buyers[0], product, here);
  assert.equal(res.status, 201, JSON.stringify(res.body));
  assert.equal(res.body.store_id, b);
  assert.ok(res.body.distance_km > 1.5 && res.body.distance_km < 2.5, `about 2 km: ${res.body.distance_km}`);
});

test('F3 a store outside the radius is never used: only it has stock, so 409', async () => {
  const { here, product, buyers } = await threeStores('f3', { a: 0, b: 0, c: 5 }, 1);
  const res = await reserveNearest(buyers[0], product, here);
  assert.equal(res.status, 409, JSON.stringify(res.body));
  assert.equal(res.body.error, 'sold_out_nearby');
});

test('F4 60 buyers at once: the nearest store (5 units) sells exactly 5, the next takes the rest, nothing oversold', { skip: NEEDS_DB }, async () => {
  const { here, product, a, b, c, buyers } = await threeStores('f4', { a: 5, b: 40, c: 100 }, 60);
  const run = await storm(buyers.map((u) => () => reserveNearest(u, product, here)));
  printSummary('F4', run);
  const won = run.results.filter((r) => r.status === 201);
  const byStore = (s: string) => won.filter((r) => r.body.store_id === s).length;
  assert.equal(byStore(a), 5, 'all of the nearest store');
  assert.equal(byStore(b), 40, 'all of the next store');
  assert.equal(byStore(c), 0, 'never the store outside the radius');
  assert.deepEqual(countStatuses(run.results), { 201: 45, 409: 15 });
  for (const s of [a, b, c]) {
    const l = (await ledger(s, product))!;
    assert.deepEqual(ledgerProblems(l), [], `${s}: ${JSON.stringify(l)}`);
  }
  assert.equal((await ledger(a, product))!.available, 0);
  assert.equal((await ledger(b, product))!.available, 0);
  assert.equal((await ledger(c, product))!.available, 100);
});

test('F5 bad input is 400 and a missing token is 401', async () => {
  const { here, product, buyers } = await threeStores('f5', { a: 1, b: 0, c: 0 }, 1);
  for (const body of [
    { product_id: product, qty: 1, lat: 91, lng: here.lng },
    { product_id: product, qty: 1, lat: here.lat, lng: 'x' },
    { product_id: product, qty: 0, ...here },
    { qty: 1, ...here },
  ]) {
    const res = await api('POST', '/api/cart/reserve-nearest', { token: buyers[0].token, body });
    assert.equal(res.status, 400, `${JSON.stringify(body)}: ${res.status}`);
  }
  assert.equal((await api('POST', '/api/cart/reserve-nearest', { body: { product_id: product, qty: 1, ...here } })).status, 401);
  assert.equal((await api('POST', '/api/eval/store-location', { body: { store_id: 'x', lat: 0, lng: 181 } })).status, 400);
});

test('F6 with the Redis geo index gone, Postgres finds the stores; a restart rebuilds the index', { skip: NEEDS_DB }, async () => {
  const compose = (...args: string[]) =>
    execFileSync('docker', ['compose', ...args], { cwd: new URL('..', import.meta.url), encoding: 'utf8' });
  const { here, product, b, buyers } = await threeStores('f6', { a: 0, b: 3, c: 3 }, 2);
  compose('exec', '-T', 'redis', 'redis-cli', 'DEL', 'stores:geo');
  const res = await reserveNearest(buyers[0], product, here);
  assert.equal(res.status, 201, JSON.stringify(res.body));
  assert.equal(res.body.store_id, b, 'the same answer, from Postgres');

  compose('restart', 'inventory');
  await waitFor('inventory healthy again', async () => (await api('GET', '/health')).status === 200, 30_000);
  const count = Number(compose('exec', '-T', 'redis', 'redis-cli', 'ZCARD', 'stores:geo').trim());
  assert.ok(count >= 3, `index rebuilt from Postgres: ${count} stores`);
  const again = await reserveNearest(buyers[1], product, here);
  assert.equal(again.status, 201, JSON.stringify(again.body));
  assert.equal(again.body.store_id, b);
});
