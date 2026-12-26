// Observability tests (M7, part 1): RED metrics reach Prometheus, the stock checks and
// outbox and consumer gauges move when they should, the dashboard is public but read-only,
// and one correlation ID finds a whole purchase in Loki.
// Prometheus and Loki are queried through Grafana's read-only data source proxy, the same
// way the dashboard reads them. O1, O2 and O6 also run against the live link; O3-O5 need
// the local database and Docker.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import {
  api, db, evalSetup, newId, reserve, storm, countStatuses, checkout, waitForOrderStatus, waitFor,
  NEEDS_DB, BASE_URL,
} from './helpers.ts';
import { LEDGER_CHECK_SQL } from '../services/inventory/src/ledgerCheck.ts';

after(() => db?.end());

function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', ...args], { cwd: new URL('..', import.meta.url), encoding: 'utf8' });
}

const PROM = '/grafana/api/datasources/proxy/uid/prometheus/api/v1';
const LOKI = '/grafana/api/datasources/proxy/uid/loki/loki/api/v1';

// The sum of an instant Prometheus query, or null when it has no series yet.
async function promValue(query: string): Promise<number | null> {
  const res = await api('GET', `${PROM}/query?query=${encodeURIComponent(query)}`);
  assert.equal(res.status, 200, `prometheus: ${res.status} ${JSON.stringify(res.body)}`);
  const series = res.body.data.result as Array<{ value: [number, string] }>;
  if (series.length === 0) return null;
  return series.reduce((sum, s) => sum + Number(s.value[1]), 0);
}

async function waitForProm(what: string, query: string, check: (v: number | null) => boolean, timeoutMs = 30_000): Promise<number | null> {
  let last: number | null = null;
  await waitFor(what, async () => check((last = await promValue(query))), timeoutMs)
    .catch((err) => { throw new Error(`${err.message}; last value: ${last}`); });
  return last;
}

const reserveCount = (status: number, code?: string) =>
  `sum(http_requests_total{service="inventory",route="/api/cart/reserve",status="${status}"${code ? `,code="${code}"` : ''}})`;

test('O1 a reserve storm shows up in Prometheus as 201s and 409 sold_out, per route', async () => {
  const store = newId('o1'), product = newId('p');
  const users = await evalSetup(store, product, 20, 50);
  const before201 = (await promValue(reserveCount(201))) ?? 0;
  const before409 = (await promValue(reserveCount(409, 'sold_out'))) ?? 0;

  const run = await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  assert.deepEqual(countStatuses(run.results), { 201: 20, 409: 30 });

  // Other traffic may add more, never less.
  await waitForProm('20 more 201s', reserveCount(201), (v) => (v ?? 0) - before201 >= 20);
  await waitForProm('30 more 409 sold_out', reserveCount(409, 'sold_out'), (v) => (v ?? 0) - before409 >= 30);
  // A rate needs two scrapes of the histogram, so right after a restart this can be empty for a few seconds.
  await waitForProm('a p95 duration for reserve',
    'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{service="inventory",route="/api/cart/reserve"}[5m])))',
    (v) => v !== null && v > 0);
});

test('O2 /metrics is hidden, the dashboard is public, and Grafana admin is not', async () => {
  assert.equal((await api('GET', '/metrics')).status, 404, 'no service metrics through the gateway');
  const dash = await api('GET', '/grafana/api/dashboards/uid/blinkut');
  assert.equal(dash.status, 200, `the dashboard loads without logging in: ${JSON.stringify(dash.body).slice(0, 200)}`);
  assert.ok(dash.body.dashboard.panels.length >= 6, 'it has panels');
  assert.ok([401, 403].includes((await api('GET', '/grafana/api/admin/settings')).status), 'admin settings need a login');
  // Grafana 13 lets viewers list data sources (every dashboard page gets the list anyway),
  // so check that the list holds no credentials, and that nobody can change one.
  const sources = await api('GET', '/grafana/api/datasources');
  if (sources.status === 200) {
    for (const ds of sources.body) {
      assert.ok(!ds.basicAuth && !ds.user && !ds.password && !ds.basicAuthPassword, `no credentials in ${JSON.stringify(ds)}`);
      assert.ok(!ds.secureJsonFields || Object.keys(ds.secureJsonFields).length === 0, `no secrets in ${JSON.stringify(ds)}`);
    }
  }
  const edit = await api('PUT', '/grafana/api/datasources/uid/prometheus', { body: { name: 'x', type: 'prometheus', access: 'proxy', url: 'http://example.com' } });
  assert.ok([401, 403].includes(edit.status), `nobody can change a data source anonymously: ${edit.status}`);
  assert.ok([401, 403].includes((await api('DELETE', '/grafana/api/datasources/uid/loki')).status), 'nor delete one');
  const save = await api('POST', '/grafana/api/dashboards/db', { body: { dashboard: { title: 'x' }, overwrite: true } });
  assert.ok([401, 403].includes(save.status), `nobody can save a dashboard anonymously: ${save.status}`);
});

test('O3 oversell and ledger mismatch read 0, and the same check does catch a broken ledger', { skip: NEEDS_DB }, async () => {
  const store = newId('o3'), product = newId('p');
  const users = await evalSetup(store, product, 10, 30);
  await storm(users.map((u) => () => reserve(u.token, store, product, 1)));
  // Wait for a scrape newer than the storm, then the live gauges must read 0.
  await new Promise((r) => setTimeout(r, 11_000));
  assert.equal(await promValue('max(blinkut_oversell_units)'), 0, 'oversell units');
  assert.equal(await promValue('max(blinkut_ledger_mismatch_products)'), 0, 'products whose reserved != open holds');

  // Break one product on purpose inside a transaction that is rolled back, so the live
  // gauges (and the judges' dashboard) never see it: a phantom hold of 11 units on 10 in stock.
  const client = await db!.connect();
  try {
    await client.query('BEGIN');
    const { rows: [clean] } = await client.query(LEDGER_CHECK_SQL);
    await client.query(
      `INSERT INTO inventory.reservations (id, user_id, store_id, product_id, qty, status, expires_at)
       VALUES ($1, 'o3-phantom', $2, $3, 11, 'HELD', now() + interval '5 minutes')`, [randomUUID(), store, product]);
    const { rows: [broken] } = await client.query(LEDGER_CHECK_SQL);
    // Before: 10 held. After: 21 held on 10 seeded, so 11 units promised beyond the stock.
    assert.equal(broken.oversell_units - clean.oversell_units, 11);
    assert.equal(broken.mismatch_products - clean.mismatch_products, 1);
  } finally {
    await client.query('ROLLBACK');
    client.release();
  }
});

test('O4 outbox backlog rises while the inventory relay is down and drains after', { skip: NEEDS_DB }, async () => {
  const store = newId('o4'), product = newId('p');
  const users = await evalSetup(store, product, 10, 5);
  const backlog = 'max(blinkut_outbox_unsent{schema="inventory"})';
  await waitForProm('backlog 0 to start', backlog, (v) => v === 0);
  compose('stop', 'inventory-relay');
  try {
    for (const u of users) assert.equal((await reserve(u.token, store, product, 1)).status, 201);
    await waitForProm('5+ unsent rows', backlog, (v) => (v ?? 0) >= 5);
  } finally {
    compose('start', 'inventory-relay');
  }
  await waitForProm('backlog drained', backlog, (v) => v === 0);
});

test('O5 consumer lag rises while the notifier is down and returns to 0 after', { skip: NEEDS_DB }, async () => {
  const store = newId('o5'), product = newId('p');
  const users = await evalSetup(store, product, 10, 2);
  const lag = 'sum(blinkut:consumer_lag{group="notifications"})';
  await waitForProm('notifier lag 0 to start', lag, (v) => v === 0);
  compose('stop', 'notifier');
  try {
    for (const u of users) {
      const r = await reserve(u.token, store, product, 1);
      const c = await checkout(u.token, r.body.reservation_id);
      await waitForOrderStatus(u.token, c.body.id, 'CONFIRMED');
    }
    await waitForProm('notifier lag 2+', lag, (v) => (v ?? 0) >= 2);
  } finally {
    compose('start', 'notifier');
  }
  await waitForProm('notifier caught up', lag, (v) => v === 0);
});

test('O6 one correlation ID finds the whole purchase in Loki, in order, with no tokens in it', async () => {
  const store = newId('o6'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  const cid = randomUUID();
  const headers = { 'x-correlation-id': cid };

  const r = await api('POST', '/api/cart/reserve', { token: user.token, headers, body: { store_id: store, product_id: product, qty: 1 } });
  assert.equal(r.status, 201);
  assert.equal(r.headers?.get('x-correlation-id'), cid, 'reserve echoes the correlation ID');
  const c = await api('POST', '/api/checkout', { token: user.token, headers: { ...headers, 'idempotency-key': randomUUID() }, body: { reservation_id: r.body.reservation_id } });
  assert.equal(c.status, 201);
  assert.equal(c.headers?.get('x-correlation-id'), cid, 'checkout echoes it too');
  await waitForOrderStatus(user.token, c.body.id, 'CONFIRMED');

  const want = ['checkout', 'inventory', 'payment-mock', 'notifier'];
  let lines: any[] = [];
  await waitFor('log lines from every service on the path', async () => {
    const q = encodeURIComponent(`{service=~".+"} |= "${cid}"`);
    const start = (Date.now() - 10 * 60_000) * 1e6;
    const res = await api('GET', `${LOKI}/query_range?query=${q}&start=${start}&limit=200&direction=forward`);
    if (res.status !== 200) return false;
    lines = res.body.data.result.flatMap((s: any) => s.values.map(([ts, line]: [string, string]) => ({ ts: BigInt(ts), line })));
    lines.sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0));
    const services = new Set(lines.map((l) => JSON.parse(l.line).service));
    return want.every((s) => services.has(s));
  }, 30_000).catch((err) => { throw new Error(`${err.message}; got ${lines.map((l) => l.line).join('\n')}`); });

  const parsed = lines.map((l) => JSON.parse(l.line));
  for (const p of parsed) {
    assert.equal(typeof p.time, 'string', `ISO time: ${JSON.stringify(p)}`);
    assert.ok(['info', 'warn', 'error'].includes(p.level), `level as a word: ${JSON.stringify(p)}`);
    assert.equal(p.correlation_id, cid, `the same correlation ID: ${JSON.stringify(p)}`);
  }
  // The purchase starts at checkout and ends with the notification.
  assert.equal(parsed[0].service, 'checkout', `first line: ${JSON.stringify(parsed[0])}`);
  assert.equal(parsed.at(-1).service, 'notifier', `last line: ${JSON.stringify(parsed.at(-1))}`);
  const all = lines.map((l) => l.line).join('\n');
  assert.ok(!all.includes(user.token) && !/bearer|eyJ[a-zA-Z0-9_-]{10,}/i.test(all), 'no tokens in the logs');
  console.log(`  [O6] ${parsed.length} lines: ${parsed.map((p) => `${p.service}: ${p.msg}`).join(' -> ')}  (${BASE_URL})`);
});
