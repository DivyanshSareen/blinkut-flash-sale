// Entry point of the checkout service.

import Fastify from 'fastify';
import { fastifyOptions, observe, dbGauge } from '../../shared/observability.ts';
import { hostname } from 'node:os';
import { config } from './config.ts';
import { pool, applySchema } from './db.ts';
import { registerCheckoutRoutes } from './checkout.ts';
import { registerWebhookRoutes } from './webhook.ts';
import { startRecovery } from './recovery.ts';

const app = Fastify(fastifyOptions());
observe(app); // logs, correlation IDs and /metrics; before any route

const instance = hostname();
app.addHook('onSend', async (_req, reply) => {
  reply.header('x-instance', instance);
});

app.get('/health', async (_req, reply) => {
  try {
    await pool.query('SELECT 1');
    return reply.send({ status: 'ok' });
  } catch {
    return reply.code(503).send({ status: 'db_unavailable' });
  }
});

dbGauge('blinkut_outbox_unsent', 'Outbox rows not yet accepted by Redpanda',
  async () => (await pool.query('SELECT count(*)::int AS n FROM outbox WHERE sent_at IS NULL')).rows[0].n,
  { schema: 'checkout' });
registerCheckoutRoutes(app);
await registerWebhookRoutes(app);

await applySchema();
const recovery = startRecovery(app.log);
await app.listen({ host: '0.0.0.0', port: config.port });

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    recovery.stop();
    await app.close();
    await pool.end();
    process.exit(0);
  });
}
