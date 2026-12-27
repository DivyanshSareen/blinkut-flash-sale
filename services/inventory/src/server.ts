// Entry point of the inventory service.

import Fastify from 'fastify';
import { fastifyOptions, observe } from '../../shared/observability.ts';
import { hostname } from 'node:os';
import { config } from './config.ts';
import { pool, applySchema } from './db.ts';
import { registerEvalRoutes } from './eval.ts';
import { registerReserveRoutes } from './reserve.ts';
import { registerInternalRoutes } from './internal.ts';
import { registerNearestRoutes, rebuildStoreIndex } from './nearest.ts';
import { startSweeper } from './sweeper.ts';
import { registerGauges } from './gauges.ts';

const app = Fastify(fastifyOptions());
observe(app); // logs, correlation IDs and /metrics; before any route

// Names the replica that answered. The race tests use it to prove two replicas served traffic.
const instance = hostname();
app.addHook('onSend', async (_req, reply) => {
  reply.header('x-instance', instance);
});

// Healthy means: the process runs and Postgres answers.
app.get('/health', async (_req, reply) => {
  try {
    await pool.query('SELECT 1');
    return reply.send({ status: 'ok' });
  } catch {
    return reply.code(503).send({ status: 'db_unavailable' });
  }
});

registerGauges();
registerEvalRoutes(app);
registerReserveRoutes(app);
registerInternalRoutes(app);
registerNearestRoutes(app);

await applySchema();
await rebuildStoreIndex(); // Redis's geo index of store locations, from Postgres
const sweeper = startSweeper(app.log);
await app.listen({ host: '0.0.0.0', port: config.port });

// docker compose stop sends SIGTERM: finish open requests, then close the pool.
for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    sweeper.stop();
    await app.close();
    await pool.end();
    process.exit(0);
  });
}
