// Shared helpers for the contract and race tests.
// The tests talk to the system only through BASE_URL, like the judges do.
// If DATABASE_URL is set (local runs), they also read Postgres to check the books.

import { createHmac, randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import pg from 'pg';

export const BASE_URL = (process.env.BASE_URL ?? 'http://localhost').replace(/\/$/, '');
export const HAS_DB = Boolean(process.env.DATABASE_URL);
export const NEEDS_DB = HAS_DB ? false : 'needs DATABASE_URL (local run)';
export const db = HAS_DB ? new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 5 }) : null;

console.log(`BASE_URL=${BASE_URL}  database checks: ${HAS_DB ? 'on' : 'off'}`);

export type Result = {
  status: number; // 0 means the request never got an HTTP answer
  body: any;
  headers: Headers | null;
  ms: number;
  error?: string;
};

export async function api(
  method: string,
  path: string,
  opts: { body?: unknown; rawBody?: string; token?: string; headers?: Record<string, string> } = {},
): Promise<Result> {
  const headers: Record<string, string> = { ...opts.headers };
  let body: string | undefined;
  if (opts.rawBody !== undefined) {
    headers['content-type'] = 'application/json';
    body = opts.rawBody; // sent byte for byte, so a signature over it stays valid
  } else if (opts.body !== undefined) {
    headers['content-type'] = 'application/json';
    body = JSON.stringify(opts.body);
  }
  if (opts.token) headers.authorization = `Bearer ${opts.token}`;

  const start = performance.now();
  try {
    const res = await fetch(BASE_URL + path, { method, headers, body, signal: AbortSignal.timeout(30_000) });
    const text = await res.text();
    let parsed: any = text;
    try {
      parsed = JSON.parse(text);
    } catch {
      // not JSON: keep the text
    }
    return { status: res.status, body: parsed, headers: res.headers, ms: performance.now() - start };
  } catch (err) {
    const e = err as Error & { cause?: { code?: string } };
    const error = e.cause?.code ?? String(e.cause ?? e); // e.g. ECONNREFUSED
    return { status: 0, body: null, headers: null, ms: performance.now() - start, error };
  }
}

export function newId(prefix: string): string {
  return `${prefix}-${randomUUID().slice(0, 8)}`;
}

// The payment mock never pays orders in stores whose id starts with this prefix
// (PAYMENT_MOCK_SKIP_PREFIX), so tests that send their own webhooks, or wait for a
// timeout, are not raced by it.
export const NOPAY_PREFIX = 'selftest-nopay-';
export function nopayStore(prefix: string): string {
  return newId(NOPAY_PREFIX + prefix);
}

export type User = { id: string; token: string };

export async function evalSetup(storeId: string, productId: string, stock: number, users: number): Promise<User[]> {
  const res = await api('POST', '/api/eval/setup', {
    body: { store_id: storeId, product_id: productId, stock, users },
  });
  if (res.status !== 200) {
    throw new Error(`eval setup failed: status ${res.status} ${JSON.stringify(res.body) ?? ''} ${res.error ?? ''}`);
  }
  return res.body.users;
}

export function reserve(token: string, storeId: string, productId: string, qty: unknown = 1): Promise<Result> {
  return api('POST', '/api/cart/reserve', { token, body: { store_id: storeId, product_id: productId, qty } });
}

// ---------- Checkout and payment webhooks ----------

// A client that does what a 429 asks: wait Retry-After seconds, then try again.
export async function reserveRetrying(user: User, store: string, product: string, maxTries = 30): Promise<{ last: Result; tries: number; saw429: boolean }> {
  let saw429 = false;
  for (let tries = 1; ; tries++) {
    const last = await reserve(user.token, store, product, 1);
    if (last.status !== 429 || tries >= maxTries) return { last, tries, saw429 };
    saw429 = true;
    const wait = Number(last.headers?.get('retry-after') ?? 1);
    await sleep(wait * 1000 + Math.random() * 200);
  }
}

export const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test';
export const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// key: null sends no Idempotency-Key header at all.
export function checkout(token: string, reservationId: unknown, key: string | null = randomUUID(), body?: unknown): Promise<Result> {
  const headers: Record<string, string> = key === null ? {} : { 'idempotency-key': key };
  return api('POST', '/api/checkout', { token, headers, body: body ?? { reservation_id: reservationId } });
}

export function getOrder(token: string, orderId: string): Promise<Result> {
  return api('GET', `/api/orders/${orderId}`, { token });
}

// X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>, as in CLAUDE.md.
export function signatureHeader(raw: string, secret = WEBHOOK_SECRET, t = Math.floor(Date.now() / 1000)): string {
  const v1 = createHmac('sha256', secret).update(`${t}.${raw}`).digest('hex');
  return `t=${t},v1=${v1}`;
}

// signature: undefined signs correctly, null sends no header, a string is sent as-is.
export function sendWebhook(
  payload: unknown,
  opts: { secret?: string; t?: number; signature?: string | null; raw?: string } = {},
): Promise<Result> {
  const raw = opts.raw ?? JSON.stringify(payload);
  const signature = opts.signature === undefined ? signatureHeader(raw, opts.secret, opts.t) : opts.signature;
  const headers: Record<string, string> = signature === null ? {} : { 'x-signature': signature };
  return api('POST', '/api/payments/webhook', { rawBody: raw, headers });
}

export function paymentEvent(orderId: string, type = 'payment.succeeded') {
  return { event_id: randomUUID(), type, order_id: orderId, amount: 9900 };
}

// Polls until the order reaches the status, so tests do not depend on exact timing.
export async function waitForOrderStatus(token: string, orderId: string, status: string, timeoutMs = 5000): Promise<Result> {
  const deadline = Date.now() + timeoutMs;
  let last: Result;
  do {
    last = await getOrder(token, orderId);
    if (last.status === 200 && last.body.status === status) return last;
    await sleep(100);
  } while (Date.now() < deadline);
  throw new Error(`order ${orderId} did not reach ${status} in ${timeoutMs} ms; last: ${last.status} ${JSON.stringify(last.body)}`);
}

// A fresh product with stock 1, one user, one hold and one checkout: the starting point of most tests.
export async function newOrder(prefix = 'ck'): Promise<{ store: string; product: string; user: User; reservationId: string; order: any }> {
  const store = nopayStore(prefix), product = newId('p');
  const [user] = await evalSetup(store, product, 1, 1);
  const r = await reserve(user.token, store, product, 1);
  if (r.status !== 201) throw new Error(`reserve failed: ${r.status} ${JSON.stringify(r.body)}`);
  const c = await checkout(user.token, r.body.reservation_id);
  if (c.status !== 201) throw new Error(`checkout failed: ${c.status} ${JSON.stringify(c.body)}`);
  return { store, product, user, reservationId: r.body.reservation_id, order: c.body };
}

// A hand-made HS256 JWT, used only to prove the server rejects tokens it did not sign.
export function signJwt(payload: object, secret: string, header: object = { alg: 'HS256', typ: 'JWT' }): string {
  const h = Buffer.from(JSON.stringify(header)).toString('base64url');
  const p = Buffer.from(JSON.stringify(payload)).toString('base64url');
  const s = createHmac('sha256', secret).update(`${h}.${p}`).digest('base64url');
  return `${h}.${p}.${s}`;
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------- Firing many requests at once ----------

export type StormResult = {
  results: (Result & { endedAt: number })[];
  maxInFlight: number; // client side: how many requests were open at the same moment
  startedAt: number;
  totalMs: number;
};

// Every call is prepared first, then all are started in the same tick.
// onResponse runs after each answer, with the number answered so far.
export async function storm(
  calls: Array<() => Promise<Result>>,
  onResponse?: (done: number) => void,
): Promise<StormResult> {
  let inFlight = 0;
  let maxInFlight = 0;
  let done = 0;
  const startedAt = performance.now();
  const wrapped = calls.map((call) => async () => {
    inFlight++;
    maxInFlight = Math.max(maxInFlight, inFlight);
    const r = await call();
    inFlight--;
    done++;
    onResponse?.(done);
    return { ...r, endedAt: performance.now() };
  });
  const results = await Promise.all(wrapped.map((f) => f()));
  return { results, maxInFlight, startedAt, totalMs: performance.now() - startedAt };
}

// Sends calls in waves of `size`, one wave every `gapMs`, so a race spans several
// sweeper ticks (the sweeper runs once a second). beforeWave(n) runs just before wave n.
export async function stormInWaves(
  calls: Array<() => Promise<Result>>,
  size: number,
  gapMs: number,
  beforeWave?: (wave: number) => Promise<void> | void,
): Promise<StormResult> {
  let inFlight = 0;
  let maxInFlight = 0;
  const startedAt = performance.now();
  const pending: Promise<Result & { endedAt: number }>[] = [];
  for (let i = 0, wave = 0; i < calls.length; i += size, wave++) {
    if (wave > 0) await sleep(gapMs);
    await beforeWave?.(wave);
    for (const call of calls.slice(i, i + size)) {
      pending.push((async () => {
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        const r = await call();
        inFlight--;
        return { ...r, endedAt: performance.now() };
      })());
    }
  }
  const results = await Promise.all(pending);
  return { results, maxInFlight, startedAt, totalMs: performance.now() - startedAt };
}

export function countStatuses(results: Result[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const r of results) counts[r.status] = (counts[r.status] ?? 0) + 1;
  return counts;
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)];
}

export function printSummary(name: string, run: StormResult, watch?: WatchResult): void {
  const ms = run.results.map((r) => r.ms).sort((a, b) => a - b);
  const counts = Object.entries(countStatuses(run.results))
    .map(([status, n]) => `${status === '0' ? 'network-error' : status}=${n}`)
    .join(' ');
  const parts = [
    `${run.results.length} requests in ${run.totalMs.toFixed(0)} ms`,
    counts,
    `p50 ${percentile(ms, 50).toFixed(0)} ms, p95 ${percentile(ms, 95).toFixed(0)} ms, max ${percentile(ms, 100).toFixed(0)} ms`,
    `max in flight ${run.maxInFlight}`,
  ];
  if (watch) parts.push(`ledger reads ${watch.reads}, problems ${watch.problems.length}`);
  console.log(`  [${name}] ${parts.join(' | ')}`);
  const firstError = run.results.find((r) => r.status === 0);
  if (firstError) console.log(`  [${name}] first network error: ${firstError.error}`);
}

// ---------- Reading Postgres (local runs only) ----------

export type Ledger = {
  available: number;
  reserved: number;
  sold: number;
  seeded: number;
  version: number;
  held: number; // sum of qty over HELD and PAYING reservations
  confirmed: number; // sum of qty over CONFIRMED reservations
};

// One statement, so every number comes from the same snapshot.
export async function ledger(storeId: string, productId: string): Promise<Ledger | undefined> {
  const { rows } = await db!.query(
    `SELECT s.available, s.reserved, s.sold, s.seeded, s.version::int AS version,
            (SELECT coalesce(sum(r.qty), 0)::int FROM inventory.reservations r
              WHERE r.store_id = s.store_id AND r.product_id = s.product_id
                AND r.status IN ('HELD', 'PAYING')) AS held,
            (SELECT coalesce(sum(r.qty), 0)::int FROM inventory.reservations r
              WHERE r.store_id = s.store_id AND r.product_id = s.product_id
                AND r.status = 'CONFIRMED') AS confirmed
       FROM inventory.stock s
      WHERE s.store_id = $1 AND s.product_id = $2`,
    [storeId, productId],
  );
  return rows[0];
}

// The rules: the stock row adds up, "reserved" matches the open holds, and "sold"
// matches the confirmed reservations. A hold returned twice keeps the first rule but
// breaks the second; a double confirm breaks the third.
// (The third assumes no eval setup ran after a confirm: setup resets sold to 0.)
export function ledgerProblems(l: Ledger): string[] {
  const problems: string[] = [];
  if (l.available < 0 || l.reserved < 0 || l.sold < 0) problems.push(`negative value: ${JSON.stringify(l)}`);
  if (l.available + l.reserved + l.sold !== l.seeded) problems.push(`available+reserved+sold != seeded: ${JSON.stringify(l)}`);
  if (l.reserved !== l.held) problems.push(`reserved != open holds: ${JSON.stringify(l)}`);
  if (l.sold !== l.confirmed) problems.push(`sold != confirmed reservations: ${JSON.stringify(l)}`);
  return problems;
}

export type WatchResult = { reads: number; problems: string[] };

// Reads the ledger about every 50 ms until stopped, collecting any broken rule.
export function watchLedger(storeId: string, productId: string): () => Promise<WatchResult> {
  if (!db) return async () => ({ reads: 0, problems: [] });
  let stopped = false;
  const result: WatchResult = { reads: 0, problems: [] };
  const loop = (async () => {
    while (!stopped) {
      const l = await ledger(storeId, productId);
      if (l) {
        result.reads++;
        result.problems.push(...ledgerProblems(l));
      }
      await sleep(50);
    }
  })();
  return async () => {
    stopped = true;
    await loop;
    return result;
  };
}

// Make every HELD hold of a product overdue, so the sweeper should pick it up.
export async function expireHolds(storeId: string, productId: string): Promise<number> {
  const res = await db!.query(
    `UPDATE inventory.reservations SET expires_at = now() - interval '1 second'
      WHERE store_id = $1 AND product_id = $2 AND status = 'HELD'`,
    [storeId, productId],
  );
  return res.rowCount ?? 0;
}

export async function countByStatus(storeId: string, productId: string): Promise<Record<string, number>> {
  const { rows } = await db!.query(
    `SELECT status, count(*)::int AS n FROM inventory.reservations
      WHERE store_id = $1 AND product_id = $2 GROUP BY status`,
    [storeId, productId],
  );
  return Object.fromEntries(rows.map((r) => [r.status, r.n]));
}

export async function waitFor(what: string, check: () => Promise<boolean>, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await sleep(100);
  }
  throw new Error(`timed out after ${timeoutMs} ms waiting for: ${what}`);
}

// Reads the messages of a topic written since sinceMs, using rpk inside the Redpanda
// container, so the tests need no Kafka library. Local runs only.
export function topicMessages(topic: string, sinceMs: number): Array<{ key: string; value: any; partition: number }> {
  const out = execFileSync('docker', ['compose', 'exec', '-T', 'redpanda',
    'rpk', 'topic', 'consume', topic, '-o', `@${sinceMs}:end`, '-f', '%p\t%k\t%v\n'],
    { cwd: new URL('..', import.meta.url), encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 });
  return out.split('\n').filter(Boolean).map((line) => {
    const [partition, key, value] = line.split('\t');
    return { partition: Number(partition), key, value: JSON.parse(value) };
  });
}
