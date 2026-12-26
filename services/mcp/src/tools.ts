// The four read-only AI ops tools. Each one asks Prometheus or Loki (over Docker's network)
// and returns plain data; the AI client that called it writes the answer.
// Every input is checked before it reaches a query: names must be plain names, text is
// quoted, and time ranges, line counts and query time are capped.

const PROMETHEUS = process.env.PROMETHEUS_URL ?? 'http://prometheus:9090';
const LOKI = process.env.LOKI_URL ?? 'http://loki:3100';
const QUERY_TIMEOUT_MS = 10_000;

const HOUR = 3600_000;
export const MAX_METRIC_RANGE_MS = 6 * HOUR;
export const MAX_LOG_RANGE_MS = 24 * HOUR;
export const MAX_LINES = 200;

// A problem the caller can fix (bad time, too long a range, a query Prometheus rejects).
// The MCP server returns its message to the AI as a tool error.
export class ToolError extends Error {}

// ---------- Small helpers ----------

async function getJson(base: string, path: string, params: Record<string, string>, source: string): Promise<any> {
  const url = `${base}${path}?${new URLSearchParams(params)}`;
  let res: Response;
  try {
    res = await fetch(url, { signal: AbortSignal.timeout(QUERY_TIMEOUT_MS) });
  } catch (err) {
    throw new ToolError(`${source} did not answer within ${QUERY_TIMEOUT_MS / 1000} s (${String(err)})`);
  }
  const text = await res.text();
  let body: any;
  try { body = JSON.parse(text); } catch { body = { error: text.trim() }; }
  if (!res.ok || body.status === 'error') throw new ToolError(`${source} refused the query: ${body.error ?? text.trim()}`);
  return body.data;
}

export function parseTime(value: string | undefined, fallback: Date, name: string): Date {
  if (value === undefined) return fallback;
  const t = new Date(value);
  if (Number.isNaN(t.getTime())) {
    throw new ToolError(`${name} must be an ISO 8601 time with an offset, like 2026-12-27T20:03:00+05:30 (IST) or 2026-12-27T14:33:00Z`);
  }
  return t;
}

// from/to with defaults, checked: from before to, and no longer than max.
function timeWindow(args: { from?: string; to?: string }, defaultMs: number, maxMs: number): { from: Date; to: Date } {
  const to = parseTime(args.to, new Date(), 'to');
  const from = parseTime(args.from, new Date(to.getTime() - defaultMs), 'from');
  if (from >= to) throw new ToolError('from must be before to');
  if (to.getTime() - from.getTime() > maxMs) throw new ToolError(`the window is longer than ${maxMs / HOUR}h; ask for a shorter one`);
  return { from, to };
}

const seconds = (t: Date) => String(t.getTime() / 1000);
const nanos = (t: Date) => String(BigInt(t.getTime()) * 1_000_000n);

// A LogQL string literal. JSON's escaping (\" and \\) is also valid in LogQL, so any text
// becomes a string to search for and never query syntax.
const logqlString = (text: string) => JSON.stringify(text);

type LogLine = Record<string, unknown> & { time: string; service: string };

// Loki returns one list per stream: flatten, parse our JSON lines, keep others as raw text.
function toLines(result: Array<{ stream: Record<string, string>; values: [string, string][] }>): LogLine[] {
  const lines = result.flatMap(({ stream, values }) => values.map(([ts, line]) => {
    const fallbackTime = new Date(Number(BigInt(ts) / 1_000_000n)).toISOString();
    try {
      const parsed = JSON.parse(line);
      if (parsed && typeof parsed === 'object') return { service: stream.service, ...parsed, time: parsed.time ?? fallbackTime };
    } catch { /* not JSON: Postgres, Redpanda */ }
    return { service: stream.service, time: fallbackTime, raw: line };
  }));
  return lines;
}

// ---------- error_summary ----------

export async function errorSummary(args: { from?: string; to?: string }) {
  const { from, to } = timeWindow(args, 5 * 60_000, MAX_LOG_RANGE_MS);
  const span = Math.max(1, Math.round((to.getTime() - from.getTime()) / 1000));
  const before = { from: new Date(from.getTime() - span * 1000), to: from };

  // Requests counted in the window: each counter's value at the window's end minus its value
  // at the start (read at `from`, the same gives the equal window before). Exact, unlike
  // increase(), which only looks at samples inside the window and so misses a jump between
  // the last scrape before the window and the first scrape in it.
  //   - a series that is new in the window (say the first inventory_unavailable ever) has
  //     no start value: all of it counts;
  //   - a service that restarted in the window starts again from 0, so end - start is
  //     negative: then its value since the restart counts.
  // Both cases fall through to the "or" branch. Counts lag by up to one 5 s scrape.
  const counted = (selector: string, by: string) => {
    const series = `http_requests_total${selector}`;
    const same = 'on (service, instance, route, method, status, code)'; // the labels to keep, too
    return `sum by (${by}) (((${series} - ${same} (${series} offset ${span}s)) >= 0) or ${same} ${series})`;
  };
  const errorsQuery = counted('{status=~"[45].."}', 'service, route, status, code');
  const requestsQuery = counted('', 'service');
  const topLogsQuery =
    `topk(10, sum by (service, level, msg) (count_over_time({level=~"warn|error"} | json msg="msg" [${span}s])))`;

  const [now, earlier, requests, topLogs] = await Promise.all([
    getJson(PROMETHEUS, '/api/v1/query', { query: errorsQuery, time: seconds(to) }, 'Prometheus'),
    getJson(PROMETHEUS, '/api/v1/query', { query: errorsQuery, time: seconds(from) }, 'Prometheus'),
    getJson(PROMETHEUS, '/api/v1/query', { query: requestsQuery, time: seconds(to) }, 'Prometheus'),
    getJson(LOKI, '/loki/api/v1/query', { query: topLogsQuery, time: nanos(to) }, 'Loki'),
  ]);

  const key = (m: Record<string, string>) => `${m.service}|${m.route}|${m.status}|${m.code}`;
  const rows = new Map<string, { service: string; route: string; status: string; code: string; count: number; before: number }>();
  for (const [list, field] of [[now.result, 'count'], [earlier.result, 'before']] as const) {
    for (const { metric, value } of list) {
      const row = rows.get(key(metric)) ??
        { service: metric.service, route: metric.route, status: metric.status, code: metric.code ?? '', count: 0, before: 0 };
      row[field] = Number(value[1]);
      rows.set(key(metric), row);
    }
  }
  const errors = [...rows.values()].filter((r) => r.count > 0 || r.before > 0)
    .sort((a, b) => (b.count - b.before) - (a.count - a.before)).slice(0, 50);

  return {
    window: { from: from.toISOString(), to: to.toISOString() },
    before: { from: before.from.toISOString(), to: before.to.toISOString() },
    note: 'count = 4xx/5xx answers in the window, before = in the equal window just before it. 409 and 429 are expected under load (sold out, shedding).',
    requests: requests.result.map((r: any) => ({ service: r.metric.service, count: Number(r.value[1]) })),
    errors,
    top_log_messages: topLogs.result.map((r: any) => ({
      service: r.metric.service, level: r.metric.level, msg: r.metric.msg, count: Number(r.value[1]),
    })),
  };
}

// ---------- query_metrics ----------

function parseStep(step: string | undefined): number {
  if (step === undefined) return 60;
  const m = /^(\d+)(s|m|h)?$/.exec(step);
  if (!m) throw new ToolError('step must look like 15s, 1m or 1h');
  return Number(m[1]) * { s: 1, m: 60, h: 3600 }[(m[2] ?? 's') as 's' | 'm' | 'h'];
}

export async function queryMetrics(args: { query: string; time?: string; start?: string; end?: string; step?: string }) {
  let data: any;
  if (args.start !== undefined || args.end !== undefined) {
    const { from, to } = timeWindow({ from: args.start, to: args.end }, HOUR, MAX_METRIC_RANGE_MS);
    const step = parseStep(args.step);
    if ((to.getTime() - from.getTime()) / 1000 / step > 1100) throw new ToolError('too many points: use a larger step');
    data = await getJson(PROMETHEUS, '/api/v1/query_range',
      { query: args.query, start: seconds(from), end: seconds(to), step: String(step) }, 'Prometheus');
  } else {
    const at = parseTime(args.time, new Date(), 'time');
    data = await getJson(PROMETHEUS, '/api/v1/query', { query: args.query, time: seconds(at) }, 'Prometheus');
  }
  const result = Array.isArray(data.result) ? data.result : [data.result];
  return {
    resultType: data.resultType,
    result: result.slice(0, 100),
    ...(result.length > 100 ? { note: `${result.length} series; showing the first 100. Aggregate with sum by (...) for fewer.` } : {}),
  };
}

// ---------- search_logs ----------

export async function searchLogs(args: {
  service?: string; level?: string; code?: string; contains?: string; from?: string; to?: string; limit?: number;
}) {
  const { from, to } = timeWindow(args, HOUR, MAX_LOG_RANGE_MS);
  // service and level are checked as plain names by the input schema before we get here.
  const labels = [
    args.service ? `service=${logqlString(args.service)}` : 'service=~".+"',
    ...(args.level ? [`level=${logqlString(args.level)}`] : []),
  ];
  let query = `{${labels.join(', ')}}`;
  if (args.code) query += ` |= ${logqlString(`"code":"${args.code}"`)}`;
  if (args.contains) query += ` |= ${logqlString(args.contains)}`;

  const data = await getJson(LOKI, '/loki/api/v1/query_range', {
    query, start: nanos(from), end: nanos(to), limit: String(args.limit ?? 50), direction: 'backward',
  }, 'Loki');
  const lines = toLines(data.result).sort((a, b) => b.time.localeCompare(a.time)).slice(0, args.limit ?? 50);
  return { query, window: { from: from.toISOString(), to: to.toISOString() }, order: 'newest first', lines };
}

// ---------- trace_request ----------

export async function traceRequest(args: { correlation_id: string; from?: string; to?: string }) {
  const { from, to } = timeWindow(args, MAX_LOG_RANGE_MS, MAX_LOG_RANGE_MS);
  const query = `{service=~".+"} |= ${logqlString(args.correlation_id)}`;
  const data = await getJson(LOKI, '/loki/api/v1/query_range', {
    query, start: nanos(from), end: nanos(to), limit: '500', direction: 'forward',
  }, 'Loki');
  const lines = toLines(data.result).sort((a, b) => a.time.localeCompare(b.time));
  return { correlation_id: args.correlation_id, order: 'oldest first', count: lines.length, lines };
}
