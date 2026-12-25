// POST /api/cart/reserve: take stock for a user and hold it for 5 minutes.

import { randomUUID } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { pool } from './db.ts';
import { config } from './config.ts';
import { userFromRequest } from '../../shared/auth.ts';
import { asObject, correlationId, isId, isIntInRange } from '../../shared/validate.ts';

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
    // 1. Token, then input. (Rate limit, sold-out flag, waiting room and write cap come on Saturday.)
    const userId = userFromRequest(req, config.jwtSecret);
    if (!userId) return reply.code(401).send({ error: 'unauthorized' });

    const body = asObject(req.body);
    if (!body || !isId(body.store_id) || !isId(body.product_id) || !isIntInRange(body.qty, 1, 10)) {
      return reply.code(400).send({ error: 'invalid_input' });
    }

    const reservationId = randomUUID();
    const result = await pool.query(RESERVE_SQL, [
      reservationId, userId, body.store_id, body.product_id, body.qty, correlationId(req),
    ]);
    if (result.rowCount === 0) return reply.code(409).send({ error: 'sold_out' });

    return reply.code(201).send({ reservation_id: reservationId });
  });
}
