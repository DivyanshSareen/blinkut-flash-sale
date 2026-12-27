// POST /api/cart/reserve: take stock for a user and hold it for 5 minutes.

import { randomUUID } from 'node:crypto';
import type { FastifyInstance, FastifyRequest } from 'fastify';
import { pool, retryOnDeadlock } from './db.ts';
import { config } from './config.ts';
import { userFromRequest } from '../../shared/auth.ts';
import { asObject, correlationId, isId, isIntInRange } from '../../shared/validate.ts';
import { redisChecks, setSoldOut, acquireWriteSlot, releaseWriteSlot } from './guard.ts';

// The statement from DESIGN.md, with explicit types on every parameter.
// One statement takes the stock, records the reservation and writes the event:
// all three happen or none do. The UPDATE locks the stock row, so buyers of the
// same product take turns, and "available >= qty" is rechecked under that lock.
// No row back means there was not enough stock.
const RESERVE_SQL = `
WITH s AS (
  UPDATE stock
  SET available = available - $5::int, reserved = reserved + $5::int, version = version + 1
  WHERE store_id = $3::text AND product_id = $4::text AND available >= $5::int
  RETURNING store_id, product_id, available, version
), r AS (
  INSERT INTO reservations (id, user_id, store_id, product_id, qty, status, expires_at)
  SELECT $1::uuid, $2::text, store_id, product_id, $5::int, 'HELD', now() + interval '5 minutes' FROM s
  RETURNING id
), o AS (
  INSERT INTO outbox (topic, key, type, version, correlation_id, data)
  SELECT 'inventory.events', store_id || ':' || product_id, 'stock.changed', version, $6::text,
         jsonb_build_object('store_id', store_id, 'product_id', product_id,
                            'available', available, 'reason', 'reserved')
  FROM s
)
SELECT r.id, s.available FROM r, s`;

export function registerReserveRoutes(app: FastifyInstance): void {
  app.post('/api/cart/reserve', async (req, reply) => {
    // Checks in DESIGN.md's order, cheapest first. Only the last step touches Postgres.
    // 1. Token, then input.
    const userId = userFromRequest(req, config.jwtSecret);
    if (!userId) return reply.code(401).send({ error: 'unauthorized' });

    const body = asObject(req.body);
    if (!body || !isId(body.store_id) || !isId(body.product_id) || !isIntInRange(body.qty, 1, 10)) {
      return reply.code(400).send({ error: 'invalid_input' });
    }
    const { store_id: store, product_id: product, qty } = body;

    // 2-4. Rate limit, sold-out flag, waiting room (Redis; skipped if Redis is down).
    const verdict = await redisChecks(userId, store, product);
    if (!verdict.ok) {
      if (verdict.retryAfter) reply.header('retry-after', String(verdict.retryAfter));
      return reply.code(verdict.status).send(verdict.body);
    }

    // 5. Write cap, then the one statement that decides.
    if (!(await acquireWriteSlot())) {
      return reply.code(429).header('retry-after', '1').send({ error: 'busy' });
    }
    try {
      const reservationId = await reserveAt(req, userId, store, product, qty);
      if (!reservationId) return reply.code(409).send({ error: 'sold_out' });
      return reply.code(201).send({ reservation_id: reservationId });
    } finally {
      releaseWriteSlot();
    }
  });
}

// The one statement that decides, shared with reserve-nearest. Returns the new
// reservation's id, or null when the store doesn't have qty units of the product.
// The caller must hold a write slot.
export async function reserveAt(req: FastifyRequest, userId: string, store: string, product: string, qty: number): Promise<string | null> {
  const reservationId = randomUUID();
  // Eval setup and the sweeper lock the stock row and a hold in opposite orders. When they
  // deadlock, a reserve queued for the same stock row can be the one Postgres cancels.
  // A cancelled statement changed nothing, so running it again is safe.
  const result = await retryOnDeadlock(
    () => pool.query(RESERVE_SQL, [reservationId, userId, store, product, qty, correlationId(req)]),
    (attempt) => req.log.warn({ attempt, store_id: store, product_id: product }, 'reserve deadlocked, retrying'),
  );
  if (result.rowCount === 0) {
    // Not enough stock. With qty 1 that means none at all: keep the flag fresh.
    if (qty === 1) setSoldOut(store, product);
    return null;
  }
  if (result.rows[0].available === 0) setSoldOut(store, product); // this took the last unit
  return reservationId;
}
