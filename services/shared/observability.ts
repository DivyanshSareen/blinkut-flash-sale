// Logs and metrics, the same for every HTTP service.
//
// Logs: one JSON line each, with time (ISO), level (a word), service, instance and, for
// anything said during a request, correlation_id. Fastify's request id IS the correlation
// ID: taken from X-Correlation-Id when the caller sends a sane one, otherwise new, and sent
// back in the X-Correlation-Id response header so a client can reuse it on its next call.
//
// Metrics (RED: rate, errors, duration), served at /metrics for Prometheus. Caddy has no
// route to /metrics, so it is reachable only inside Docker's network.
//   http_requests_total{route, method, status, code}   code: the "error" field of a 4xx/5xx
//   http_request_duration_seconds{route, method}        a histogram, for p95
// Every series also carries service="<name>".

import { hostname } from 'node:os';
import client from 'prom-client';
import type { FastifyInstance, FastifyServerOptions } from 'fastify';
import { pickCorrelationId } from './validate.ts';

export const SERVICE = process.env.SERVICE_NAME ?? 'unknown';

export function fastifyOptions(): FastifyServerOptions {
  return {
    logger: {
      base: { service: SERVICE, instance: hostname() },
      timestamp: () => `,"time":"${new Date().toISOString()}"`,
      formatters: { level: (label: string) => ({ level: label }) },
    },
    disableRequestLogging: true, // one line per request would be thousands a second under load
    genReqId: (raw) => pickCorrelationId(raw.headers['x-correlation-id']),
    requestIdLogLabel: 'correlation_id',
  };
}

export const registry = new client.Registry();
registry.setDefaultLabels({ service: SERVICE });
client.collectDefaultMetrics({ register: registry }); // CPU, memory, event loop lag

const requests = new client.Counter({
  name: 'http_requests_total',
  help: 'HTTP requests by route, method, status and error code',
  labelNames: ['route', 'method', 'status', 'code'],
  registers: [registry],
});

const duration = new client.Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request duration by route and method',
  labelNames: ['route', 'method'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [registry],
});

// "sold_out", "waiting_room", ... or Fastify's own "Internal Server Error" as internal_server_error.
function errorCode(payload: unknown): string {
  if (typeof payload !== 'string') return '';
  try {
    const error = JSON.parse(payload).error;
    return typeof error === 'string' ? error.toLowerCase().replace(/\W+/g, '_').slice(0, 50) : '';
  } catch {
    return '';
  }
}

// Call before registering routes, so the hooks also cover routes added in plugins.
export function observe(app: FastifyInstance): void {
  const codes = new WeakMap<object, string>();

  app.addHook('onSend', async (req, reply, payload) => {
    reply.header('x-correlation-id', req.id);
    if (reply.statusCode >= 400) codes.set(req, errorCode(payload));
    return payload;
  });

  app.addHook('onResponse', async (req, reply) => {
    const route = req.routeOptions.url ?? 'unmatched'; // the pattern, e.g. /api/orders/:id
    if (route === '/metrics' || route === '/health') return;
    const code = codes.get(req) ?? '';
    requests.inc({ route, method: req.method, status: String(reply.statusCode), code });
    duration.observe({ route, method: req.method }, reply.elapsedTime / 1000);
    if (reply.statusCode >= 500) req.log.error({ route, status: reply.statusCode, code }, 'request failed');
  });

  app.get('/metrics', async (_req, reply) => {
    return reply.header('content-type', registry.contentType).send(await registry.metrics());
  });
}

// A gauge whose value is read from Postgres each time Prometheus scrapes. If the query
// fails, the gauge reads NaN rather than a reassuring 0.
export function dbGauge(name: string, help: string, read: () => Promise<number>, labels: Record<string, string> = {}): void {
  new client.Gauge({
    name, help, labelNames: Object.keys(labels), registers: [registry],
    async collect() {
      try {
        this.set(labels, await read());
      } catch {
        this.set(labels, NaN);
      }
    },
  });
}
