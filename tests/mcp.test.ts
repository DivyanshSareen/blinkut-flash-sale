// MCP server tests (M7, part 2): the AI ops tools answer from real logs and metrics.
// They speak raw JSON-RPC over HTTP, as any MCP client does, so a failure here is ours,
// not a client library's. M1, M2 and M4-M6 also run against the live link (they need
// MCP_TOKEN); M3 stops inventory, so it needs the local stack and Docker.

import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import {
  api, db, evalSetup, newId, reserve, checkout, waitForOrderStatus, waitFor, NEEDS_DB, type User,
} from './helpers.ts';

after(() => db?.end());

const TOKEN = process.env.MCP_TOKEN ?? '';

function compose(...args: string[]): string {
  return execFileSync('docker', ['compose', ...args], { cwd: new URL('..', import.meta.url), encoding: 'utf8' });
}

let nextId = 1;
async function rpc(method: string, params: object, token = TOKEN) {
  return api('POST', '/mcp', {
    headers: { accept: 'application/json, text/event-stream', ...(token ? { authorization: `Bearer ${token}` } : {}) },
    body: { jsonrpc: '2.0', id: nextId++, method, params },
  });
}

// Calls a tool. Returns its JSON answer, or { error } when the tool (or argument checking) refused.
async function tool(name: string, args: object): Promise<any> {
  const res = await rpc('tools/call', { name, arguments: args });
  assert.equal(res.status, 200, `tools/call ${name}: ${res.status} ${JSON.stringify(res.body)}`);
  if (res.body.error) return { error: res.body.error.message };
  const text = res.body.result.content.map((c: any) => c.text).join('');
  if (res.body.result.isError) return { error: text };
  return JSON.parse(text);
}

// A real purchase under a known correlation ID, paid by the payment mock.
async function purchase(user: User, store: string, product: string, cid: string): Promise<string> {
  const headers = { 'x-correlation-id': cid };
  const r = await api('POST', '/api/cart/reserve', { token: user.token, headers, body: { store_id: store, product_id: product, qty: 1 } });
  assert.equal(r.status, 201);
  const c = await api('POST', '/api/checkout', {
    token: user.token, headers: { ...headers, 'idempotency-key': randomUUID() }, body: { reservation_id: r.body.reservation_id },
  });
  assert.equal(c.status, 201);
  await waitForOrderStatus(user.token, c.body.id, 'CONFIRMED');
  return c.body.id;
}

test('M1 no token or a wrong token gets 401', async () => {
  assert.equal((await rpc('tools/list', {}, '')).status, 401);
  assert.equal((await rpc('tools/list', {}, 'wrong-token')).status, 401);
});

test('M2 a client can initialize and sees the four tools with input schemas', async () => {
  assert.ok(TOKEN, 'MCP_TOKEN must be set (it is in .env)');
  const init = await rpc('initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'tests', version: '1' } });
  assert.equal(init.status, 200, JSON.stringify(init.body));
  assert.ok(init.body.result.serverInfo.name, 'the server names itself');
  assert.ok(init.body.result.capabilities.tools, 'and offers tools');

  const list = await rpc('tools/list', {});
  const tools = list.body.result.tools;
  assert.deepEqual(tools.map((t: any) => t.name).sort(), ['error_summary', 'query_metrics', 'search_logs', 'trace_request']);
  for (const t of tools) {
    assert.equal(t.inputSchema.type, 'object', `${t.name} has an input schema`);
    assert.ok(t.description.length > 40, `${t.name} explains itself to the AI`);
  }
});

test('M3 inventory down: error_summary shows checkout 503 inventory_unavailable and the error log lines', { skip: NEEDS_DB }, async () => {
  const store = newId('m3'), product = newId('p');
  const users = await evalSetup(store, product, 10, 5);
  const holds = [];
  for (const u of users) {
    const r = await reserve(u.token, store, product, 1);
    assert.equal(r.status, 201);
    holds.push({ u, id: r.body.reservation_id });
  }
  const from = new Date();
  compose('stop', 'inventory');
  try {
    for (const { u, id } of holds) {
      const c = await checkout(u.token, id);
      assert.equal(c.status, 503, JSON.stringify(c.body));
      assert.equal(c.body.error, 'inventory_unavailable');
    }
  } finally {
    compose('start', 'inventory'); // keeps however many copies were running
    await waitFor('inventory healthy again', async () => (await api('GET', '/health')).status === 200, 30_000);
  }

  let summary: any;
  await waitFor('error_summary shows the 503s', async () => {
    summary = await tool('error_summary', { from: from.toISOString(), to: new Date().toISOString() });
    const row = summary.errors?.find((e: any) => e.service === 'checkout' && e.route === '/api/checkout' && e.status === '503' && e.code === 'inventory_unavailable');
    return row && row.count >= 5;
  }, 30_000).catch((err) => { throw new Error(`${err.message}; last: ${JSON.stringify(summary)}`); });

  const row = summary.errors.find((e: any) => e.service === 'checkout' && e.code === 'inventory_unavailable');
  assert.ok(row.count > row.before, `more than in the window before: ${JSON.stringify(row)}`);
  assert.ok(summary.before.from && summary.before.to, 'it says which window it compared with');
  assert.ok(summary.top_log_messages.some((m: any) => m.service === 'checkout' && m.level === 'error'),
    `the checkout error lines are cited: ${JSON.stringify(summary.top_log_messages)}`);
  console.log(`  [M3] ${JSON.stringify(row)}; top logs: ${JSON.stringify(summary.top_log_messages.slice(0, 3))}`);
});

test('M4 trace_request returns a purchase, every service on its path, oldest first', async () => {
  const store = newId('m4'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  const cid = randomUUID();
  await purchase(user, store, product, cid);

  let trace: any;
  await waitFor('the whole purchase in the trace', async () => {
    trace = await tool('trace_request', { correlation_id: cid });
    const services = new Set(trace.lines?.map((l: any) => l.service));
    return ['checkout', 'inventory', 'payment-mock', 'notifier'].every((s) => services.has(s));
  }, 30_000).catch((err) => { throw new Error(`${err.message}; last: ${JSON.stringify(trace)}`); });

  const times = trace.lines.map((l: any) => l.time);
  assert.deepEqual(times, [...times].sort(), 'oldest first');
  assert.ok(trace.lines.every((l: any) => l.correlation_id === cid));
  assert.equal(trace.lines[0].msg, 'checkout started');
  assert.equal(trace.lines.at(-1).msg, 'notification sent');
});

test('M5 search_logs filters by service and text, caps the lines, and refuses a query injection', async () => {
  const store = newId('m5'), product = newId('p');
  const [user] = await evalSetup(store, product, 5, 1);
  const cid = randomUUID();
  await purchase(user, store, product, cid);

  let found: any;
  await waitFor('checkout lines for the purchase', async () => {
    found = await tool('search_logs', { service: 'checkout', contains: cid });
    return found.lines?.length >= 4;
  }, 30_000).catch((err) => { throw new Error(`${err.message}; last: ${JSON.stringify(found)}`); });
  assert.ok(found.lines.every((l: any) => l.service === 'checkout' && l.correlation_id === cid), 'only checkout, only this purchase');

  const capped = await tool('search_logs', { service: 'checkout', limit: 3 });
  assert.ok(capped.lines.length <= 3, `at most 3 lines: ${capped.lines?.length}`);

  for (const service of ['x"} or {service=~".+"', 'checkout"}|="', '../etc']) {
    const bad = await tool('search_logs', { service });
    assert.ok(bad.error, `refused: ${service} -> ${JSON.stringify(bad).slice(0, 200)}`);
  }
  assert.ok((await tool('search_logs', { limit: 5000 })).error, 'more than 200 lines is refused');
  // Text is a filter, never query syntax: quotes and backslashes in it are just characters.
  const quoted = await tool('search_logs', { contains: '"} |= "' });
  assert.ok(!quoted.error && Array.isArray(quoted.lines), `quotes are searched for, not run: ${JSON.stringify(quoted).slice(0, 200)}`);
});

test('M6 query_metrics answers a query and explains a bad one', async () => {
  const ok = await tool('query_metrics', { query: 'sum by (service) (http_requests_total)' });
  assert.ok(Array.isArray(ok.result) && ok.result.length > 0, JSON.stringify(ok).slice(0, 300));

  const range = await tool('query_metrics', {
    query: 'sum(rate(http_requests_total[1m]))',
    start: new Date(Date.now() - 30 * 60_000).toISOString(), end: new Date().toISOString(), step: '60s',
  });
  assert.equal(range.resultType, 'matrix', JSON.stringify(range).slice(0, 300));

  const bad = await tool('query_metrics', { query: 'sum((' });
  assert.match(bad.error ?? '', /parse|unexpected|syntax/i, `Prometheus's reason: ${JSON.stringify(bad)}`);
  const tooLong = await tool('query_metrics', {
    query: 'up', start: new Date(Date.now() - 7 * 3600_000).toISOString(), end: new Date().toISOString(), step: '60s',
  });
  assert.match(tooLong.error ?? '', /6 ?h/i, `ranges over 6 hours are refused: ${JSON.stringify(tooLong)}`);
});
