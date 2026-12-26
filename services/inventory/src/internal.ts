// Routes only checkout calls: start payment, confirm and release a reservation.
// Caddy blocks /internal from outside, and every call must carry the service token.
//
// Each change is one statement that updates the reservation only if it is still in the
// expected state, so two competing changes (confirm vs the sweeper's expiry) cannot both
// win. Each is safe to repeat: if nothing changed but the reservation already has the
// target state for this order, the route still reports success.

import type { FastifyInstance, FastifyBaseLogger } from 'fastify';
import { config } from './config.ts';
import { pool, retryOnDeadlock } from './db.ts';
import { hasServiceToken } from '../../shared/auth.ts';
import { asObject, isId, isUuid } from '../../shared/validate.ts';
import { clearSoldOut } from './guard.ts';

// HELD -> PAYING for this order, hold extended to 180 s.
// Already PAYING (same user): a repeat whose first reply was lost, maybe with a new
// Idempotency-Key and so a new order id. The order id already stored is kept and returned,
// and checkout uses it, so the order is written under the id inventory knows. Without this,
// a lost reply would lock the unit for 180 s for every retry with a fresh key.
// Both branches require the hold not to have run out.
// Also returns the price, so checkout can charge the right amount.
const START_PAYMENT_SQL = `
WITH r AS (
  UPDATE reservations
  SET status = 'PAYING',
      order_id = CASE WHEN status = 'HELD' THEN $2::uuid ELSE order_id END,
      expires_at = now() + interval '180 seconds', updated_at = now()
  WHERE id = $1::uuid AND user_id = $3::text AND expires_at > now() AND status IN ('HELD', 'PAYING')
  RETURNING store_id, product_id, qty, order_id
)
SELECT r.store_id, r.product_id, r.qty, r.order_id, p.price
FROM r JOIN products p ON p.store_id = r.store_id AND p.product_id = r.product_id`;

// PAYING -> CONFIRMED, and the units move from reserved to sold.
// available does not change, so no stock.changed event is written.
const CONFIRM_SQL = `
WITH r AS (
  UPDATE reservations SET status = 'CONFIRMED', updated_at = now()
  WHERE id = $1::uuid AND order_id = $2::uuid AND status = 'PAYING'
  RETURNING store_id, product_id, qty
)
UPDATE stock SET reserved = stock.reserved - r.qty, sold = stock.sold + r.qty, version = stock.version + 1
FROM r
WHERE stock.store_id = r.store_id AND stock.product_id = r.product_id
RETURNING stock.store_id`;

// PAYING -> RELEASED, and the units go back from reserved to available.
const RELEASE_SQL = `
WITH r AS (
  UPDATE reservations SET status = 'RELEASED', updated_at = now()
  WHERE id = $1::uuid AND order_id = $2::uuid AND status = 'PAYING'
  RETURNING store_id, product_id, qty
), s AS (
  UPDATE stock SET available = stock.available + r.qty, reserved = stock.reserved - r.qty, version = stock.version + 1
  FROM r
  WHERE stock.store_id = r.store_id AND stock.product_id = r.product_id
  RETURNING stock.store_id, stock.product_id, stock.available, stock.version
), o AS (
  INSERT INTO outbox (topic, key, type, version, correlation_id, data)
  SELECT 'inventory.events', store_id || ':' || product_id, 'stock.changed', version, $3::text,
         jsonb_build_object('store_id', store_id, 'product_id', product_id,
                            'available', available, 'reason', 'released')
  FROM s
)
SELECT store_id, product_id FROM s`;

async function currentState(id: string): Promise<{ status: string; order_id: string | null } | undefined> {
  const { rows } = await pool.query('SELECT status, order_id FROM reservations WHERE id = $1', [id]);
  return rows[0];
}

function deadlockLogger(log: FastifyBaseLogger, route: string) {
  return (attempt: number) => log.warn({ attempt, route }, 'deadlocked, retrying');
}

export function registerInternalRoutes(app: FastifyInstance): void {
  app.register(async (internal) => {
    internal.addHook('onRequest', async (req, reply) => {
      if (!hasServiceToken(req, config.serviceToken)) return reply.code(401).send({ error: 'unauthorized' });
    });

    internal.post<{ Params: { id: string } }>('/internal/reservations/:id/start-payment', async (req, reply) => {
      const body = asObject(req.body);
      if (!isUuid(req.params.id) || !body || !isUuid(body.order_id) || !isId(body.user_id)) {
        return reply.code(400).send({ error: 'invalid_input' });
      }
      const { rows } = await retryOnDeadlock(
        () => pool.query(START_PAYMENT_SQL, [req.params.id, body.order_id, body.user_id]),
        deadlockLogger(req.log, 'start-payment'),
      );
      // No row: unknown, someone else's, expired, or no longer HELD or PAYING.
      if (rows.length === 0) return reply.code(409).send({ error: 'reservation_unavailable' });
      req.log.info({ reservation_id: req.params.id, order_id: body.order_id }, 'hold moved to paying');
      return reply.send(rows[0]);
    });

    internal.post<{ Params: { id: string } }>('/internal/reservations/:id/confirm', async (req, reply) => {
      const body = asObject(req.body);
      if (!isUuid(req.params.id) || !body || !isUuid(body.order_id)) return reply.code(400).send({ error: 'invalid_input' });

      const result = await retryOnDeadlock(
        () => pool.query(CONFIRM_SQL, [req.params.id, body.order_id]),
        deadlockLogger(req.log, 'confirm'),
      );
      if (result.rowCount === 1) {
        req.log.info({ reservation_id: req.params.id, order_id: body.order_id }, 'reservation confirmed');
        return reply.send({ status: 'CONFIRMED' });
      }

      const state = await currentState(req.params.id);
      if (!state) return reply.code(404).send({ error: 'not_found' });
      if (state.status === 'CONFIRMED' && state.order_id === body.order_id) return reply.send({ status: 'CONFIRMED' });
      // Expired or released first: checkout refunds the payment.
      return reply.code(409).send({ error: 'not_confirmable', status: state.status });
    });

    internal.post<{ Params: { id: string } }>('/internal/reservations/:id/release', async (req, reply) => {
      const body = asObject(req.body);
      if (!isUuid(req.params.id) || !body || !isUuid(body.order_id)) return reply.code(400).send({ error: 'invalid_input' });

      const correlation = typeof req.headers['x-correlation-id'] === 'string' ? req.headers['x-correlation-id'] : null;
      const result = await retryOnDeadlock(
        () => pool.query(RELEASE_SQL, [req.params.id, body.order_id, correlation]),
        deadlockLogger(req.log, 'release'),
      );
      if (result.rowCount === 1) {
        clearSoldOut(result.rows[0].store_id, result.rows[0].product_id); // stock came back
        req.log.info({ reservation_id: req.params.id, order_id: body.order_id }, 'reservation released');
        return reply.send({ status: 'RELEASED' });
      }

      const state = await currentState(req.params.id);
      if (!state) return reply.code(404).send({ error: 'not_found' });
      // Already released for this order, or the sweeper expired it: either way the stock is back.
      if ((state.status === 'RELEASED' && state.order_id === body.order_id) || state.status === 'EXPIRED') {
        return reply.send({ status: state.status });
      }
      return reply.code(409).send({ error: 'not_releasable', status: state.status });
    });
  });
}
