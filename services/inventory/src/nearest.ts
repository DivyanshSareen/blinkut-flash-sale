// Bonus: fulfil from the nearest store that has stock.
//
// POST /api/cart/reserve-nearest {product_id, qty, lat, lng}
//   1. Find stores within RADIUS_KM, nearest first. Redis answers from its geo index
//      (stores:geo); if Redis is down or slow, Postgres answers from store_locations.
//      This only suggests where to try: it knows nothing about stock.
//   2. Try them in order with the same one-statement reserve as /api/cart/reserve.
//      Postgres decides each try, so two buyers chasing the last unit of the nearest store
//      can't both get it: the loser's statement updates no row and moves to the next store.
//   Stores whose sold-out flag is set are skipped without touching Postgres.
//
// POST /api/eval/store-location {store_id, lat, lng}: where a store is. Eval mode only,
// like eval setup, so the judges' tests can place stores. Saved in Postgres, then Redis.

import type { FastifyInstance } from 'fastify';
import { config } from './config.ts';
import { pool } from './db.ts';
import { reserveAt } from './reserve.ts';
import { rateLimit, soldOutFlag, waitingRoom, acquireWriteSlot, releaseWriteSlot } from './guard.ts';
import { connectRedis, withTimeout } from '../../shared/redis.ts';
import { userFromRequest } from '../../shared/auth.ts';
import { asObject, isId, isIntInRange } from '../../shared/validate.ts';

const redis = connectRedis(config.redisUrl);
const GEO_KEY = 'stores:geo';
const RADIUS_KM = 10;
const MAX_STORES = 10; // the most stores one request will try
const REDIS_TIMEOUT_MS = 100;

type NearStore = { store_id: string; distance_km: number };

const isNumberIn = (v: unknown, min: number, max: number): v is number =>
  typeof v === 'number' && Number.isFinite(v) && v >= min && v <= max;

// Great-circle distance (haversine) in SQL, for when Redis can't answer.
// $1 lat, $2 lng, $3 radius in km, $4 how many.
const NEAREST_SQL = `
SELECT store_id, distance_km FROM (
  SELECT store_id,
         6371 * 2 * asin(sqrt(power(sin(radians(lat - $1) / 2), 2)
                            + cos(radians($1)) * cos(radians(lat)) * power(sin(radians(lng - $2) / 2), 2))) AS distance_km
    FROM store_locations
) d
WHERE distance_km <= $3
ORDER BY distance_km
LIMIT $4`;

export async function nearestStores(lat: number, lng: number): Promise<NearStore[]> {
  if (redis.isReady) {
    try {
      const reply = (await withTimeout(redis.sendCommand([
        'GEOSEARCH', GEO_KEY, 'FROMLONLAT', String(lng), String(lat),
        'BYRADIUS', String(RADIUS_KM), 'km', 'ASC', 'COUNT', String(MAX_STORES), 'WITHDIST',
      ]), REDIS_TIMEOUT_MS)) as Array<[string, string]>;
      // None found: maybe there are none, or maybe the index is missing (Redis was down when
      // a store was placed). Postgres settles it, so a missing index never means "sold out".
      if (reply.length > 0) return reply.map(([store, km]) => ({ store_id: store, distance_km: Number(km) }));
    } catch {
      // fall through to Postgres
    }
  }
  const { rows } = await pool.query(NEAREST_SQL, [lat, lng, RADIUS_KM, MAX_STORES]);
  return rows.map((r) => ({ store_id: r.store_id, distance_km: Number(r.distance_km) }));
}

// Best effort: if Redis is down now, the index is rebuilt from Postgres at the next start.
function indexStore(store: string, lat: number, lng: number): Promise<unknown> {
  return withTimeout(redis.sendCommand(['GEOADD', GEO_KEY, String(lng), String(lat), store]), 500).catch(() => {});
}

// At start: copy every store location into Redis, so the index never misses one.
export async function rebuildStoreIndex(): Promise<void> {
  for (let i = 0; i < 50 && !redis.isReady; i++) await new Promise((r) => setTimeout(r, 100));
  const { rows } = await pool.query('SELECT store_id, lat, lng FROM store_locations');
  for (const r of rows) await indexStore(r.store_id, r.lat, r.lng);
}

export function registerNearestRoutes(app: FastifyInstance): void {
  app.post('/api/eval/store-location', async (req, reply) => {
    if (!config.evalMode) return reply.code(404).send({ error: 'not_found' });
    const body = asObject(req.body);
    if (!body || !isId(body.store_id) || !isNumberIn(body.lat, -90, 90) || !isNumberIn(body.lng, -180, 180)) {
      return reply.code(400).send({ error: 'invalid_input' });
    }
    const { store_id: store, lat, lng } = body;
    await pool.query(
      `INSERT INTO store_locations (store_id, lat, lng) VALUES ($1, $2, $3)
       ON CONFLICT (store_id) DO UPDATE SET lat = EXCLUDED.lat, lng = EXCLUDED.lng`,
      [store, lat, lng]);
    await indexStore(store, lat, lng);
    return reply.send({ store_id: store, lat, lng });
  });

  app.post('/api/cart/reserve-nearest', async (req, reply) => {
    const userId = userFromRequest(req, config.jwtSecret);
    if (!userId) return reply.code(401).send({ error: 'unauthorized' });

    const body = asObject(req.body);
    if (!body || !isId(body.product_id) || !isIntInRange(body.qty, 1, 10)
      || !isNumberIn(body.lat, -90, 90) || !isNumberIn(body.lng, -180, 180)) {
      return reply.code(400).send({ error: 'invalid_input' });
    }
    const { product_id: product, qty, lat, lng } = body;

    // Once per request, however many stores it tries.
    const limited = await rateLimit(userId);
    if (limited) return reply.code(429).header('retry-after', String(limited.retryAfter)).send(limited.body);

    const stores = await nearestStores(lat, lng);

    // One write slot for the whole request.
    if (!(await acquireWriteSlot())) {
      return reply.code(429).header('retry-after', '1').send({ error: 'busy' });
    }
    try {
      for (const { store_id: store, distance_km } of stores) {
        if (await soldOutFlag(store, product)) continue;
        // The buyer queues at the store we'd fulfil from. If they must wait there, they wait,
        // rather than jumping the queue by trying a farther store.
        const wait = await waitingRoom(userId, store, product);
        if (wait) return reply.code(429).header('retry-after', String(wait.retryAfter)).send(wait.body);

        const reservationId = await reserveAt(req, userId, store, product, qty);
        if (reservationId) {
          req.log.info({ store_id: store, product_id: product, distance_km, tried: stores.length }, 'reserved at the nearest store with stock');
          return reply.code(201).send({ reservation_id: reservationId, store_id: store, distance_km: Math.round(distance_km * 100) / 100 });
        }
      }
      return reply.code(409).send({ error: 'sold_out_nearby' });
    } finally {
      releaseWriteSlot();
    }
  });
}
