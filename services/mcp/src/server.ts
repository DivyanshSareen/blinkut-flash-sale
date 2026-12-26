// MCP server: four read-only AI ops tools over Streamable HTTP at POST /mcp.
// An AI client (Claude Code, Claude Desktop, the MCP Inspector) connects with the read-only
// token from the README, calls the tools, and writes the answer itself. This server never
// calls an AI model.
//
// Stateless: every POST builds a fresh MCP server and transport, answers, and forgets.
// No sessions to keep, so it can restart or run as several copies without breaking clients.

import { timingSafeEqual } from 'node:crypto';
import Fastify from 'fastify';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { z } from 'zod';
import { fastifyOptions, observe } from '../../shared/observability.ts';
import { ToolError, MAX_LINES, errorSummary, queryMetrics, searchLogs, traceRequest } from './tools.ts';

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

const PORT = Number(process.env.PORT ?? 3000);
const TOKEN = Buffer.from(`Bearer ${required('MCP_TOKEN')}`);
const MAX_IN_FLIGHT = 5; // tool calls at once; each runs at most 10 s

const app = Fastify(fastifyOptions());
observe(app);

const TIME = 'ISO 8601 with an offset, e.g. 2026-12-27T20:03:00+05:30 (IST) or 2026-12-27T14:33:00Z (UTC)';
const name = z.string().regex(/^[a-z][a-z0-9-]{0,39}$/, 'a plain service name such as checkout');

// What each tool returns goes back to the AI as JSON text; a ToolError goes back as a tool
// error with its message, so the AI can fix its question and try again.
async function answer(log: typeof app.log, tool: string, run: () => Promise<unknown>) {
  const started = Date.now();
  try {
    const result = await run();
    log.info({ tool, ms: Date.now() - started }, 'tool call');
    return { content: [{ type: 'text' as const, text: JSON.stringify(result) }] };
  } catch (err) {
    if (!(err instanceof ToolError)) throw err; // a bug: the SDK reports it as an error
    log.info({ tool, ms: Date.now() - started, refused: err.message }, 'tool call refused');
    return { isError: true, content: [{ type: 'text' as const, text: err.message }] };
  }
}

function buildServer(log: typeof app.log): McpServer {
  const server = new McpServer({ name: 'blinkut-ops', version: '1.0.0' });

  server.registerTool('error_summary', {
    title: 'Error summary',
    description: 'Start here for "why did errors spike at <time>?". Counts 4xx/5xx answers by service, route, status and ' +
      'error code in a window, next to the equal window just before it, plus total requests per service and the 10 most ' +
      `common warning/error log messages in the window. Default: the last 5 minutes. Times: ${TIME}. ` +
      'For a spike "at 20:03", ask for about 20:00 to 20:06.',
    inputSchema: { from: z.string().optional().describe(`window start, ${TIME}`), to: z.string().optional().describe(`window end, ${TIME}`) },
    annotations: { readOnlyHint: true },
  }, (args) => answer(log, 'error_summary', () => errorSummary(args)));

  server.registerTool('query_metrics', {
    title: 'Query metrics',
    description: 'Runs a PromQL query on Prometheus. Instant by default (at `time`, or now); give start and end (at most 6h ' +
      'apart) and a step for a range. Useful series: http_requests_total{service,route,method,status,code}, ' +
      'http_request_duration_seconds_bucket{service,route} (use histogram_quantile), blinkut_oversell_units, ' +
      'blinkut_ledger_mismatch_products, blinkut_outbox_unsent{schema}, blinkut:consumer_lag{group,topic}. ' +
      `Times: ${TIME}.`,
    inputSchema: {
      query: z.string().min(1).max(2000).describe('PromQL'),
      time: z.string().optional().describe(`instant query time, ${TIME}`),
      start: z.string().optional().describe(`range start, ${TIME}`),
      end: z.string().optional().describe(`range end, ${TIME}`),
      step: z.string().optional().describe('range step such as 15s, 1m or 5m; default 60s'),
    },
    annotations: { readOnlyHint: true },
  }, (args) => answer(log, 'query_metrics', () => queryMetrics(args)));

  server.registerTool('search_logs', {
    title: 'Search logs',
    description: 'Finds log lines, newest first, filtered by service (inventory, checkout, catalog, notifier, payment-mock, ' +
      'restock, inventory-relay, checkout-relay, postgres, redpanda, redis, caddy), level (info, warn, error), error code ' +
      `(such as inventory_unavailable) and text. Default: the last hour; at most 24h and ${MAX_LINES} lines. Times: ${TIME}. ` +
      'Each line is JSON with time, level, service, msg and, for requests, correlation_id.',
    inputSchema: {
      service: name.optional(),
      level: z.enum(['info', 'warn', 'error']).optional(),
      code: z.string().regex(/^[a-z0-9_]{1,50}$/, 'an error code such as inventory_unavailable').optional(),
      contains: z.string().min(1).max(200).optional().describe('plain text the line must contain'),
      from: z.string().optional().describe(`window start, ${TIME}`),
      to: z.string().optional().describe(`window end, ${TIME}`),
      limit: z.number().int().min(1).max(MAX_LINES).optional().describe(`lines to return, default 50, at most ${MAX_LINES}`),
    },
    annotations: { readOnlyHint: true },
  }, (args) => answer(log, 'search_logs', () => searchLogs(args)));

  server.registerTool('trace_request', {
    title: 'Trace request',
    description: 'Every log line for one correlation ID, oldest first, across all services: one purchase from checkout ' +
      'through inventory, the payment webhook and the notification. Find IDs in search_logs results or in the ' +
      `X-Correlation-Id response header. Default: the last 24h. Times: ${TIME}.`,
    inputSchema: {
      correlation_id: z.string().regex(/^[\w.:-]{1,100}$/, 'a correlation ID such as a UUID'),
      from: z.string().optional().describe(`window start, ${TIME}`),
      to: z.string().optional().describe(`window end, ${TIME}`),
    },
    annotations: { readOnlyHint: true },
  }, (args) => answer(log, 'trace_request', () => traceRequest(args)));

  return server;
}

app.get('/health', async () => ({ status: 'ok' }));

let inFlight = 0;

app.post('/mcp', async (req, reply) => {
  const given = Buffer.from(req.headers.authorization ?? '');
  if (given.length !== TOKEN.length || !timingSafeEqual(given, TOKEN)) {
    return reply.code(401).send({ error: 'unauthorized' });
  }
  if (inFlight >= MAX_IN_FLIGHT) return reply.code(429).header('retry-after', '1').send({ error: 'busy' });

  inFlight++;
  const server = buildServer(req.log);
  const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
  reply.raw.on('close', () => {
    inFlight--;
    void transport.close();
    void server.close();
  });
  reply.hijack(); // the transport writes the response itself
  reply.raw.setHeader('x-correlation-id', req.id);
  await server.connect(transport);
  await transport.handleRequest(req.raw, reply.raw, req.body);
});

// Stateless: no event stream to open and no session to end.
app.get('/mcp', async (_req, reply) => reply.code(405).header('allow', 'POST').send({ error: 'method_not_allowed' }));
app.delete('/mcp', async (_req, reply) => reply.code(405).header('allow', 'POST').send({ error: 'method_not_allowed' }));

await app.listen({ host: '0.0.0.0', port: PORT });
