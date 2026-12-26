// Race and pressure tests. One passing run can be luck, so the main race repeats,
// and a watcher reads Postgres every ~50 ms during each race (local runs).

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import {
  db, evalSetup, newId, reserve, storm, countStatuses, printSummary, watchLedger,
  ledger, ledgerProblems, expireHolds, countByStatus, waitFor, stormInWaves, reserveRetrying, NEEDS_DB, type Result,
} from './helpers.ts';

after(() => db?.end());

// With EXPECT_INSTANCES=2 and `docker compose up --scale inventory=2`,
// R1 also proves both replicas answered.
const EXPECT_INSTANCES = Number(process.env.EXPECT_INSTANCES ?? 0);

function statusesOnly(results: Result[], allowed: number[]) {
  const bad = results.filter((r) => !allowed.includes(r.status));
  assert.equal(bad.length, 0,
    `unexpected answers: ${JSON.stringify(countStatuses(bad))} first: ${JSON.stringify(bad[0]?.body ?? bad[0]?.error)}`);
}

for (let round = 1; round <= 5; round++) {
  test(`R1 round ${round}/5: 500 users race for 100 units, exactly 100 win`, async () => {
    const store = newId('r1'), product = newId('p');
    const users = await evalSetup(store, product, 100, 500);

    const stopWatch = watchLedger(store, product);
    const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
    const watch = await stopWatch();
    printSummary(`R1 round ${round}`, run, watch);

    assert.deepEqual(countStatuses(run.results), { 201: 100, 409: 400 });

    const winners = run.results.map((r, i) => ({ r, user: users[i] })).filter((x) => x.r.status === 201);
    assert.equal(new Set(winners.map((w) => w.r.body.reservation_id)).size, 100, 'distinct reservation ids');
    assert.equal(new Set(winners.map((w) => w.user.id)).size, 100, 'distinct winning users');

    assert.equal((await reserve(users[0].token, store, product, 1)).status, 409, 'one more reserve after the race');

    if (EXPECT_INSTANCES > 1) {
      const seen = new Set(run.results.map((r) => r.headers?.get('x-instance')).filter(Boolean));
      assert.ok(seen.size >= EXPECT_INSTANCES, `answers came from ${seen.size} instance(s), expected ${EXPECT_INSTANCES}`);
    }

    if (db) {
      const l = (await ledger(store, product))!;
      assert.deepEqual(
        { available: l.available, reserved: l.reserved, sold: l.sold, seeded: l.seeded, held: l.held },
        { available: 0, reserved: 100, sold: 0, seeded: 100, held: 100 },
      );
      assert.deepEqual(await countByStatus(store, product), { HELD: 100 });
      assert.deepEqual(watch.problems, []);
      assert.ok(watch.reads > 0, 'the watcher must have read the ledger during the race');
    }
  });
}

test('R2 mixed qty 1-5: units granted + final available = 100, no 409 that would have fit', async () => {
  const store = newId('r2'), product = newId('p');
  const users = await evalSetup(store, product, 100, 500);
  const qtys = users.map(() => 1 + Math.floor(Math.random() * 5));

  const stopWatch = watchLedger(store, product);
  const run = await storm(users.map((u, i) => () => reserve(u.token, store, product, qtys[i])));
  const watch = await stopWatch();
  printSummary('R2', run, watch);

  statusesOnly(run.results, [201, 409]);
  const granted = run.results.reduce((sum, r, i) => sum + (r.status === 201 ? qtys[i] : 0), 0);
  assert.ok(granted <= 100, `granted ${granted} units out of 100`);
  const finalAvailable = 100 - granted;

  // Stock only goes down, so a 409 for qty <= final available is a certain bug.
  const wrong409 = run.results.filter((r, i) => r.status === 409 && qtys[i] <= finalAvailable);
  assert.equal(wrong409.length, 0, `${wrong409.length} requests got 409 although ${finalAvailable} units were left`);

  if (db) {
    const l = (await ledger(store, product))!;
    assert.equal(l.available, finalAvailable);
    assert.equal(l.reserved, granted);
    assert.deepEqual(ledgerProblems(l), []);
    assert.deepEqual(watch.problems, []);
  }
});

test('R3 two products at once, 250 users each for 50 units: no leak between them', async () => {
  const store = newId('r3');
  const pa = newId('pa'), pb = newId('pb');
  const ua = await evalSetup(store, pa, 50, 250);
  const ub = await evalSetup(store, pb, 50, 250);

  // Interleave the two products so their requests overlap.
  const calls: Array<() => Promise<Result>> = [];
  const product: string[] = [];
  for (let i = 0; i < 250; i++) {
    calls.push(() => reserve(ua[i].token, store, pa, 1)); product.push(pa);
    calls.push(() => reserve(ub[i].token, store, pb, 1)); product.push(pb);
  }
  const stopA = watchLedger(store, pa), stopB = watchLedger(store, pb);
  const run = await storm(calls);
  const wa = await stopA(), wb = await stopB();
  printSummary('R3', run, { reads: wa.reads + wb.reads, problems: [...wa.problems, ...wb.problems] });

  for (const p of [pa, pb]) {
    const mine = run.results.filter((_, i) => product[i] === p);
    assert.deepEqual(countStatuses(mine), { 201: 50, 409: 200 }, `product ${p}`);
  }
  if (db) {
    for (const p of [pa, pb]) {
      const l = (await ledger(store, p))!;
      assert.deepEqual({ available: l.available, reserved: l.reserved }, { available: 0, reserved: 50 }, p);
      assert.deepEqual(ledgerProblems(l), []);
    }
    assert.deepEqual([...wa.problems, ...wb.problems], []);
  }
});

test('R4 sweeper returns all 50 overdue holds on one product', { skip: NEEDS_DB }, async () => {
  const store = newId('r4'), product = newId('p');
  const users = await evalSetup(store, product, 100, 50);
  const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  assert.deepEqual(countStatuses(run.results), { 201: 50 });

  const stopWatch = watchLedger(store, product);
  assert.equal(await expireHolds(store, product), 50);
  await waitFor('all 50 units back', async () => (await ledger(store, product))!.available === 100, 5000);
  const watch = await stopWatch();
  console.log(`  [R4] ledger reads ${watch.reads}, problems ${watch.problems.length}`);

  const l = (await ledger(store, product))!;
  assert.deepEqual({ available: l.available, reserved: l.reserved, held: l.held }, { available: 100, reserved: 0, held: 0 });
  assert.deepEqual(await countByStatus(store, product), { EXPIRED: 50 });
  const { rows } = await db!.query(
    `SELECT count(*)::int AS n FROM inventory.outbox
      WHERE key = $1 AND type = 'stock.changed' AND data->>'reason' = 'expired'`, [`${store}:${product}`]);
  assert.equal(rows[0].n, 50, 'one stock.changed event per expired hold');
  assert.deepEqual(watch.problems, []);
});

test('R4b sweeper returns 2,000 overdue holds on 2 products (long enough for two replicas to sweep at once)', { skip: NEEDS_DB }, async () => {
  const store = newId('r4b');
  const pa = newId('pa'), pb = newId('pb');
  const ua = await evalSetup(store, pa, 1000, 1000);
  const ub = await evalSetup(store, pb, 1000, 1000);
  // Setup only: this test is about the sweeper, so a client that retries on 429 (as a real
  // one would) makes sure every user gets a hold even if spike protection sheds some at first.
  for (const [p, users] of [[pa, ua], [pb, ub]] as const) {
    const results = await Promise.all(users.map((u) => reserveRetrying(u, store, p)));
    assert.deepEqual(countStatuses(results.map((x) => x.last)), { 201: 1000 }, `holds on ${p}`);
  }

  const stopA = watchLedger(store, pa), stopB = watchLedger(store, pb);
  const started = performance.now();
  assert.equal(await expireHolds(store, pa) + await expireHolds(store, pb), 2000);
  await waitFor('all 2,000 units back', async () =>
    (await ledger(store, pa))!.available === 1000 && (await ledger(store, pb))!.available === 1000, 30_000);
  const wa = await stopA(), wb = await stopB();
  console.log(`  [R4b] 2000 holds returned in ${(performance.now() - started).toFixed(0)} ms | ledger reads ${wa.reads + wb.reads}, problems ${wa.problems.length + wb.problems.length}`);

  for (const p of [pa, pb]) {
    const l = (await ledger(store, p))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved, held: l.held }, { available: 1000, reserved: 0, held: 0 }, p);
    assert.deepEqual(await countByStatus(store, p), { EXPIRED: 1000 }, p);
    const { rows } = await db!.query(
      `SELECT count(*)::int AS n FROM inventory.outbox
        WHERE key = $1 AND type = 'stock.changed' AND data->>'reason' = 'expired'`, [`${store}:${p}`]);
    assert.equal(rows[0].n, 1000, `one stock.changed event per expired hold on ${p}`);
  }
  assert.deepEqual([...wa.problems, ...wb.problems], []);
});

test('R5 sweeper racing 300 new reserves sent over 3 s: no hold returned twice, nothing oversold', { skip: NEEDS_DB }, async () => {
  const store = newId('r5'), product = newId('p');
  const users = await evalSetup(store, product, 100, 350);
  const first = await storm(users.slice(0, 50).map((u) => () => reserve(u.token, store, product, 1)));
  assert.deepEqual(countStatuses(first.results), { 201: 50 });

  const stopWatch = watchLedger(store, product);
  assert.equal(await expireHolds(store, product), 50);
  // 30 waves of 10, one every 100 ms: about 3 s, so sweeper ticks fall inside the storm.
  const run = await stormInWaves(users.slice(50).map((u) => () => reserve(u.token, store, product, 1)), 10, 100);
  await waitFor('sweeper finished', async () => {
    const { rows } = await db!.query(
      `SELECT count(*)::int AS n FROM inventory.reservations
        WHERE store_id = $1 AND product_id = $2 AND status = 'HELD' AND expires_at < now()`, [store, product]);
    return rows[0].n === 0;
  });
  const watch = await stopWatch();
  printSummary('R5', run, watch);

  // Proof that the race happened: an old hold expired before the last new hold was made.
  const { rows: [t] } = await db!.query(
    `SELECT (SELECT min(updated_at) FROM inventory.reservations
              WHERE store_id = $1 AND product_id = $2 AND status = 'EXPIRED') AS first_expiry,
            (SELECT max(created_at) FROM inventory.reservations
              WHERE store_id = $1 AND product_id = $2 AND status = 'HELD') AS last_new_hold`,
    [store, product]);
  console.log(`  [R5] first expiry ${t.first_expiry.toISOString()}, last new hold ${t.last_new_hold.toISOString()}`);
  assert.ok(t.first_expiry < t.last_new_hold, 'the sweeper must have returned stock while reserves were still arriving');

  statusesOnly(run.results, [201, 409]);
  const wins = run.results.filter((r) => r.status === 201).length;
  // 50 units were free from the start and the sweeper returned 50 more mid-storm.
  assert.equal(wins, 100, 'all 100 units sold: the 50 free ones and the 50 the sweeper returned');

  const l = (await ledger(store, product))!;
  assert.deepEqual(
    { available: l.available, reserved: l.reserved, held: l.held },
    { available: 0, reserved: 100, held: 100 },
  );
  assert.deepEqual(await countByStatus(store, product), { EXPIRED: 50, HELD: 100 });
  assert.deepEqual(watch.problems, []);
});

test('R6 eval setup during reserves and a busy sweeper, then every hold expires: the books still balance', { skip: NEEDS_DB }, async () => {
  const store = newId('r6'), product = newId('p');
  const key = `${store}:${product}`;
  const users = await evalSetup(store, product, 100, 400);

  // 40 waves of 10, one every 75 ms: about 3 s. Before each wave, every open hold is made
  // overdue, so the sweeper is always busy. Eval setup re-seeds to 60 at waves 10, 20 and 30.
  const setups: Promise<number>[] = [];
  const stopWatch = watchLedger(store, product);
  const run = await stormInWaves(users.map((u) => () => reserve(u.token, store, product, 1)), 10, 75, async (wave) => {
    await expireHolds(store, product);
    if (wave === 10 || wave === 20 || wave === 30) {
      setups.push(evalSetup(store, product, 60, 0).then(() => 200, () => 500));
    }
  });
  const setupStatuses = await Promise.all(setups);
  printSummary('R6 storm', run);

  assert.deepEqual(setupStatuses, [200, 200, 200], 'every eval setup must succeed');
  statusesOnly(run.results, [201, 409]);

  // Proof that the race happened.
  const { rows: setupEvents } = await db!.query(
    `SELECT created_at FROM inventory.outbox
      WHERE key = $1 AND type = 'stock.changed' AND data->>'reason' = 'eval_setup' ORDER BY id`, [key]);
  assert.equal(setupEvents.length, 4, 'the first setup plus three during the storm');
  const lastSetupStart = setupEvents[3].created_at;
  const { rows: [after] } = await db!.query(
    `SELECT count(*)::int AS n FROM inventory.reservations
      WHERE store_id = $1 AND product_id = $2 AND created_at > $3`, [store, product, lastSetupStart]);
  console.log(`  [R6] reserves that succeeded after the last setup started: ${after.n}`);
  assert.ok(after.n > 0, 'at least one reserve must succeed after a setup started');

  const before = await countByStatus(store, product);
  console.log(`  [R6] holds before the final expiry: ${JSON.stringify(before)}`);
  assert.ok((before.EXPIRED ?? 0) > 0, 'the sweeper must have expired at least one hold');
  assert.ok((before.RELEASED ?? 0) > 0, 'eval setup must have released at least one hold');
  const mid = (await ledger(store, product))!;
  assert.ok(mid.reserved > 0, 'there must be open holds left for the final expiry to return');

  // Let every hold expire, then wait for the sweeper to hand all of them back.
  await expireHolds(store, product);
  await waitFor('every hold expired and returned', async () => {
    const l = (await ledger(store, product))!;
    return l.reserved === 0 && l.held === 0;
  }, 8000);
  const watch = await stopWatch();
  console.log(`  [R6] ledger reads ${watch.reads}, problems ${watch.problems.length}`);

  const l = (await ledger(store, product))!;
  assert.deepEqual(
    { available: l.available, reserved: l.reserved, sold: l.sold, seeded: l.seeded },
    { available: 60, reserved: 0, sold: 0, seeded: 60 },
  );
  assert.equal(l.available + l.reserved + l.sold, l.seeded);
  const byStatus = await countByStatus(store, product);
  assert.equal(byStatus.HELD ?? 0, 0);
  assert.equal(byStatus.PAYING ?? 0, 0);
  assert.deepEqual(watch.problems, []);
});

test('R8 pool pressure: 500 reserves that all fit queue for 20 connections, none fail', async () => {
  const store = newId('r8'), product = newId('p');
  const users = await evalSetup(store, product, 1000, 500);
  const stopWatch = watchLedger(store, product);
  const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  const watch = await stopWatch();
  printSummary('R8', run, watch);

  assert.deepEqual(countStatuses(run.results), { 201: 500 });
  if (db) {
    const l = (await ledger(store, product))!;
    assert.deepEqual({ available: l.available, reserved: l.reserved }, { available: 500, reserved: 500 });
    assert.deepEqual(watch.problems, []);
  }
});
