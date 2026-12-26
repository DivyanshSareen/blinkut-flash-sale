// Spike protection tests (M5): the checks reserve runs before Postgres, in DESIGN.md's
// order: rate limit, sold-out flag, waiting room, write cap. And with Redis down, reserve
// still never oversells. L1-L4 also run against the live link; L5 and L6 restart
// containers, so they need the local stack.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import {
  api, db, evalSetup, newId, reserve, storm, countStatuses, printSummary, ledger, ledgerProblems,
  reserveRetrying, waitFor, sleep, HAS_DB, NEEDS_DB, type Result, type User,
} from './helpers.ts';

after(() => db?.end());

const repoRoot = new URL('..', import.meta.url);
function compose(args: string[], env: Record<string, string> = {}): string {
  return execFileSync('docker', ['compose', ...args], { cwd: repoRoot, encoding: 'utf8', env: { ...process.env, ...env } });
}
function redis(...args: string[]): string {
  return compose(['exec', '-T', 'redis', 'redis-cli', ...args]).trim();
}
const soldOutKey = (store: string, product: string) => `soldout:${store}:${product}`;

test('L1 rate limit: one user sending 15 reserves at once gets 10 through, then 429 with Retry-After', async () => {
  const store = newId('l1'), product = newId('p');
  const [user] = await evalSetup(store, product, 100, 1);
  const run = await storm(Array.from({ length: 15 }, () => () => reserve(user.token, store, product, 1)));
  printSummary('L1', run);
  const counts = countStatuses(run.results);
  // A token bucket of 10, refilled at 10 a second: the burst takes ~20 ms, so at most one
  // extra token can drip in while it runs.
  assert.ok(counts[201] === 10 || counts[201] === 11, `expected 10 or 11 created, got ${JSON.stringify(counts)}`);
  assert.equal(counts[201] + counts[429], 15, JSON.stringify(counts));
  for (const r of run.results.filter((x) => x.status === 429)) {
    assert.ok(Number(r.headers?.get('retry-after')) >= 1, 'every 429 says when to come back');
    assert.equal(r.body.error, 'rate_limited');
  }
  if (HAS_DB) assert.equal((await ledger(store, product))!.reserved, counts[201], 'only the 201s took stock');
});

test('L2 sold-out flag: selling the last unit sets it; stock coming back clears it', { skip: NEEDS_DB }, async () => {
  const store = newId('l2'), product = newId('p');
  const [a, b] = await evalSetup(store, product, 1, 2);
  const won = await reserve(a.token, store, product, 1);
  assert.equal(won.status, 201);
  assert.equal(redis('EXISTS', soldOutKey(store, product)), '1', 'the last unit set the flag');
  assert.equal((await reserve(b.token, store, product, 1)).status, 409);

  // Make the flag long-lived, so only an explicit delete (not its 1 s lifetime) can clear it.
  redis('SET', soldOutKey(store, product), '1', 'EX', '60');
  await db!.query(`UPDATE inventory.reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, [won.body.reservation_id]);
  await waitFor('the sweeper returns the unit', async () => (await ledger(store, product))!.available === 1);
  assert.equal(redis('EXISTS', soldOutKey(store, product)), '0', 'the sweeper deleted the flag');
  assert.equal((await reserve(b.token, store, product, 1)).status, 201, 'so the returned unit can be bought at once');
});

test('L3 eval setup clears the sold-out flag and the waiting room for its product', { skip: NEEDS_DB }, async () => {
  const store = newId('l3'), product = newId('p');
  const [a] = await evalSetup(store, product, 1, 1);
  assert.equal((await reserve(a.token, store, product, 1)).status, 201);
  redis('SET', soldOutKey(store, product), '1', 'EX', '60');
  assert.notEqual(redis('EXISTS', `wr:${store}:${product}`), '0', 'the reserve created the waiting room');

  const [fresh] = await evalSetup(store, product, 1, 1);
  assert.equal(redis('EXISTS', soldOutKey(store, product)), '0');
  assert.equal(redis('EXISTS', `wr:${store}:${product}`, `wr:${store}:${product}:tickets`), '0');
  assert.equal((await reserve(fresh.token, store, product, 1)).status, 201, 'the re-seeded unit can be bought at once');
});

test('L4 waiting room: 1,500 users at once on one product, ~1,000 pass, the rest are told when to come back and all get in', async () => {
  const store = newId('l4'), product = newId('p');
  const users = await evalSetup(store, product, 2000, 1500);
  const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  printSummary('L4 first wave', run);
  const counts = countStatuses(run.results);
  assert.equal(counts[201] + counts[429], 1500, JSON.stringify(counts));
  // Burst 1,000, then 200 a second. Everyone the waiting room let through either got a hold
  // (201) or was then turned away by the write cap ('busy'), so together they are ~1,000+.
  const busy = run.results.filter((r) => r.status === 429 && r.body.error === 'busy').length;
  const passedRoom = counts[201] + busy;
  assert.ok(passedRoom >= 1000 && passedRoom <= 1300, `expected ~1,000 past the waiting room, got 201=${counts[201]} busy=${busy}`);
  const waiting = run.results.map((r, i) => ({ r, user: users[i] })).filter((x) => x.r.status === 429);
  // Most 429s come from the waiting room. A few may be 'busy': they passed the waiting room
  // but the write cap's queue was full or too slow, which is also load shedding.
  for (const { r } of waiting) {
    assert.ok(['waiting_room', 'busy'].includes(r.body.error), `unexpected 429: ${JSON.stringify(r.body)}`);
    if (r.body.error === 'waiting_room') assert.ok(r.body.position >= 1, `a queue position: ${JSON.stringify(r.body)}`);
    assert.ok(Number(r.headers?.get('retry-after')) >= 1, 'every 429 says when to come back');
  }
  // At most 1,300 got past the waiting room (checked above), so it must have held back at
  // least 200 of the 1,500 itself. A slow wave lets more refill in, so 200 is the floor.
  const inRoom = waiting.filter((w) => w.r.body.error === 'waiting_room');
  assert.ok(inRoom.length >= 200, `expected the waiting room to hold back at least 200, got ${inRoom.length} (busy: ${waiting.length - inRoom.length})`);
  const maxPosition = Math.max(0, ...inRoom.map((w) => w.r.body.position));

  const started = Date.now();
  const retries = await Promise.all(waiting.map((w) => reserveRetrying(w.user, store, product)));
  const finals = countStatuses(retries.map((x) => x.last));
  console.log(`  [L4] ${waiting.length} waited (last position ${maxPosition}); after retrying: ${JSON.stringify(finals)} in ${Date.now() - started} ms, max tries ${Math.max(...retries.map((x) => x.tries))}`);
  assert.deepEqual(finals, { 201: waiting.length }, 'everyone who waited got in');
  if (HAS_DB) {
    const l = (await ledger(store, product))!;
    assert.equal(l.reserved, 1500);
    assert.deepEqual(ledgerProblems(l), []);
  }
});

test('L5 a very low write cap with clients that retry on 429: still exactly 100 of 500 win', { skip: NEEDS_DB }, async () => {
  // Keep however many inventory copies are running: a plain `up` would scale back to one.
  const copies = String(compose(['ps', '-q', 'inventory']).trim().split('\n').filter(Boolean).length);
  compose(['up', '-d', '--wait', '--no-deps', '--scale', `inventory=${copies}`, 'inventory'], { WRITE_CAP: '2', WRITE_QUEUE: '10' });
  try {
    await sleep(1500); // Caddy looks inventory up again every second
    const store = newId('l5'), product = newId('p');
    const users = await evalSetup(store, product, 100, 500);
    const started = Date.now();
    const results = await Promise.all(users.map((u) => reserveRetrying(u, store, product)));
    const finals = countStatuses(results.map((x) => x.last));
    const shed = results.filter((x) => x.saw429).length;
    console.log(`  [L5] write cap 2, queue 10: ${shed} users were told 429 at least once; final ${JSON.stringify(finals)} in ${Date.now() - started} ms`);
    assert.ok(shed > 0, 'the cap really shed load');
    assert.deepEqual(finals, { 201: 100, 409: 400 });
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved }, { available: 0, reserved: 100 });
    assert.deepEqual(ledgerProblems(l), []);
  } finally {
    compose(['up', '-d', '--wait', '--no-deps', '--scale', `inventory=${copies}`, 'inventory']); // back to the defaults
    await sleep(1500);
  }
});

test('L6 Redis down: reserve still sells exactly 100 of 100 and the catalog still answers; Redis back: nothing lost', { skip: NEEDS_DB }, async () => {
  const store = newId('l6'), product = newId('p');
  const users = await evalSetup(store, product, 100, 500);
  // Every catalog copy keeps its own 1-second copy, and with Redis down each serves its own.
  // So wait until several reads in a row (round-robin over the copies) all show the product.
  await waitFor('every catalog copy lists the product', async () => {
    for (let i = 0; i < 4; i++) {
      if ((await api('GET', `/api/stores/${store}/products`)).body?.[0]?.available !== 100) return false;
    }
    return true;
  }, 8000);

  compose(['stop', 'redis']);
  try {
    const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
    printSummary('L6 redis down', run);
    assert.deepEqual(countStatuses(run.results), { 201: 100, 409: 400 });
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved }, { available: 0, reserved: 100 });

    const cat = await api('GET', `/api/stores/${store}/products`);
    assert.equal(cat.status, 200, 'the catalog serves its last copy');
    assert.equal(cat.body[0].product_id, product);
  } finally {
    compose(['start', 'redis']);
  }
  await waitFor('redis answers again', async () => {
    try { return redis('PING') === 'PONG'; } catch { return false; }
  }, 15_000);
  // Saved to disk: the catalog still has the product after the restart, and catches up.
  await waitFor('the catalog shows the sold-out stock', async () =>
    (await api('GET', `/api/stores/${store}/products`)).body?.[0]?.available === 0, 15_000);
});
