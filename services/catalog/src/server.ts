// Catalog service: GET /api/stores/:storeId/products, served from Redis only. It never
// calls inventory, so it keeps answering when inventory is slow or down. A consumer in
// the same process keeps Redis up to date from inventory.events.

import Fastify from 'fastify';
import { fastifyOptions, observe } from '../../shared/observability.ts';
import { hostname } from 'node:os';
import { config } from './config.ts';
import { applyEvent, readStore, type Product } from './model.ts';
import { connectRedis, untilReady } from '../../shared/redis.ts';
import { createKafka, ensureTopics } from '../../shared/kafka.ts';
import { runConsumer } from '../../shared/consumer.ts';
import { isId } from '../../shared/validate.ts';

const app = Fastify(fastifyOptions());
observe(app); // logs, correlation IDs and /metrics; before any route
const redis = connectRedis(config.redisUrl);

const instance = hostname();
app.addHook('onSend', async (_req, reply) => {
  reply.header('x-instance', instance);
});

app.get('/health', async (_req, reply) => {
  try {
    await redis.ping();
    return reply.send({ status: 'ok' });
  } catch {
    return reply.code(503).send({ status: 'redis_unavailable' });
  }
});

// A 1-second copy per store in this process: under a read spike most requests never
// reach Redis, and if Redis goes down the last copy is still served.
const CACHE_MS = 1000;
const cache = new Map<string, { at: number; items: Product[] }>();

app.get<{ Params: { storeId: string } }>('/api/stores/:storeId/products', async (req, reply) => {
  const store = req.params.storeId;
  if (!isId(store)) return reply.send([]); // no store can have such an id
  const cached = cache.get(store);
  if (cached && Date.now() - cached.at < CACHE_MS) return reply.send(cached.items);
  try {
    const items = await readStore(redis, store);
    if (cache.size > 10_000) cache.clear(); // keeps memory bounded
    cache.set(store, { at: Date.now(), items });
    return reply.send(items);
  } catch (err) {
    if (cached) {
      req.log.warn({ err: String(err), store }, 'redis unavailable, serving the last copy');
      return reply.send(cached.items);
    }
    return reply.code(503).header('retry-after', '1').send({ error: 'catalog_unavailable' });
  }
});

const kafka = createKafka(config.kafkaBrokers, 'catalog');
await ensureTopics(kafka);
const consumer = await runConsumer({
  kafka,
  groupId: 'catalog',
  topic: 'inventory.events',
  fromBeginning: true, // a brand-new catalog builds itself from the whole history
  handle: async (event) => {
    await untilReady(redis); // Redis down: pause here rather than skip the event
    await applyEvent(redis, event);
  },
});

await app.listen({ host: '0.0.0.0', port: config.port });

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    await consumer.disconnect();
    await app.close();
    await redis.quit();
    process.exit(0);
  });
}
