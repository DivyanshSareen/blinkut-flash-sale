// POST /api/checkout: saga steps 1 to 3 from DESIGN.md.
//   1. Claim (user, Idempotency-Key) with a request hash, an order id and a 30 s lock.
//   2. Ask inventory to move the reservation to PAYING (500 ms timeout).
//   3. In one transaction: insert the order, write payment.requested, store the response.
// Only a 201 is stored. A 409 or 503 unlocks the key, so a retry is decided afresh.

import { createHash, randomUUID } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { config } from './config.ts';
import { pool, withTransaction, insertOutbox } from './db.ts';
import { startPayment } from './inventoryClient.ts';
import { orderJson, type Order } from './orders.ts';
import { userFromRequest } from '../../shared/auth.ts';
import { asObject, correlationId, isUuid } from '../../shared/validate.ts';

type Claim =
  | { kind: 'new' | 'resume'; orderId: string } // go ahead with this order id
  | { kind: 'replay'; status: number; body: unknown } // finished before: send the stored answer
  | { kind: 'mismatch' } // same key, different request
  | { kind: 'busy' }; // the first request is still running

async function claimKey(userId: string, key: string, requestHash: string): Promise<Claim> {
  const inserted = await pool.query(
    `INSERT INTO idempotency_keys (user_id, key, request_hash, order_id, locked_until)
     VALUES ($1, $2, $3, $4, now() + interval '30 seconds')
     ON CONFLICT DO NOTHING RETURNING order_id`,
    [userId, key, requestHash, randomUUID()],
  );
  if (inserted.rowCount === 1) return { kind: 'new', orderId: inserted.rows[0].order_id };

  const { rows: [row] } = await pool.query(
    `SELECT request_hash, order_id, response_status, response_body, coalesce(locked_until > now(), false) AS locked
       FROM idempotency_keys WHERE user_id = $1 AND key = $2`,
    [userId, key],
  );
  if (row.request_hash !== requestHash) return { kind: 'mismatch' };
  if (row.response_status !== null) return { kind: 'replay', status: row.response_status, body: row.response_body };
  if (row.locked) return { kind: 'busy' };

  // The lock has lapsed (the first request died or gave up): take it over, keeping the order id.
  const taken = await pool.query(
    `UPDATE idempotency_keys SET locked_until = now() + interval '30 seconds'
      WHERE user_id = $1 AND key = $2 AND response_status IS NULL
        AND (locked_until IS NULL OR locked_until <= now())
      RETURNING order_id`,
    [userId, key],
  );
  return taken.rowCount === 1 ? { kind: 'resume', orderId: taken.rows[0].order_id } : { kind: 'busy' };
}

function unlockKey(userId: string, key: string) {
  return pool.query(
    'UPDATE idempotency_keys SET locked_until = NULL WHERE user_id = $1 AND key = $2 AND response_status IS NULL',
    [userId, key],
  );
}

function storeResponse(userId: string, key: string, status: number, body: unknown) {
  return pool.query(
    `UPDATE idempotency_keys SET response_status = $3, response_body = $4::jsonb, locked_until = NULL
      WHERE user_id = $1 AND key = $2`,
    [userId, key, status, JSON.stringify(body)],
  );
}

export function registerCheckoutRoutes(app: FastifyInstance): void {
  app.post('/api/checkout', async (req, reply) => {
    const userId = userFromRequest(req, config.jwtSecret);
    if (!userId) return reply.code(401).send({ error: 'unauthorized' });

    const key = req.headers['idempotency-key'];
    if (typeof key !== 'string' || key.length === 0 || key.length > 200) {
      return reply.code(400).send({ error: 'idempotency_key_required' });
    }
    const reservationId = asObject(req.body)?.reservation_id;
    if (!isUuid(reservationId)) return reply.code(400).send({ error: 'invalid_input' });

    const corrId = correlationId(req);
    const requestHash = createHash('sha256').update(reservationId).digest('hex');

    // Step 1
    const claim = await claimKey(userId, key, requestHash);
    if (claim.kind === 'replay') return reply.code(claim.status).send(claim.body);
    if (claim.kind === 'mismatch') return reply.code(422).send({ error: 'idempotency_key_reused' });
    if (claim.kind === 'busy') return reply.code(409).send({ error: 'request_in_progress' });

    // The reservation may already have an order (made with another key): return that one.
    const { rows: [existing] } = await pool.query<Order>('SELECT * FROM orders WHERE reservation_id = $1', [reservationId]);
    if (existing) {
      if (existing.user_id !== userId) {
        await unlockKey(userId, key);
        return reply.code(409).send({ error: 'reservation_unavailable' });
      }
      await storeResponse(userId, key, 201, orderJson(existing));
      return reply.code(201).send(orderJson(existing));
    }

    // Step 2
    req.log.info({ reservation_id: reservationId, order_id: claim.orderId }, 'checkout started');
    const hold = await startPayment(reservationId, claim.orderId, userId, corrId);
    if (!hold) {
      await unlockKey(userId, key);
      return reply.code(503).header('retry-after', '1').send({ error: 'inventory_unavailable' });
    }
    if (hold.status !== 200) {
      await unlockKey(userId, key);
      return reply.code(409).send({ error: 'reservation_unavailable' });
    }

    // Step 3. The order id comes from inventory: usually our own claim.orderId, but if an
    // earlier attempt (with another key) moved the hold to PAYING and lost the reply, it is
    // that attempt's id. ON CONFLICT DO NOTHING covers both unique keys (id and reservation_id)
    // in case that earlier attempt is still running and inserts the same order first.
    let isNew = false;
    const order = await withTransaction(async (client) => {
      const inserted = await client.query<Order>(
        `INSERT INTO orders (id, user_id, reservation_id, store_id, product_id, qty, amount, status, correlation_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING_PAYMENT', $8)
         ON CONFLICT DO NOTHING RETURNING *`,
        [hold.body.order_id, userId, reservationId, hold.body.store_id, hold.body.product_id,
          hold.body.qty, hold.body.qty * hold.body.price, corrId],
      );
      let created = inserted.rows[0];
      if (created) {
        isNew = true;
        await insertOutbox(client, {
          topic: 'payments.commands', key: created.id, type: 'payment.requested', correlationId: corrId,
          data: { order_id: created.id, amount: created.amount, store_id: created.store_id },
        });
      } else {
        ({ rows: [created] } = await client.query<Order>('SELECT * FROM orders WHERE reservation_id = $1', [reservationId]));
      }
      await client.query(
        `UPDATE idempotency_keys SET response_status = 201, response_body = $3::jsonb, locked_until = NULL
          WHERE user_id = $1 AND key = $2`,
        [userId, key, JSON.stringify(orderJson(created))],
      );
      return created;
    });
    if (isNew) req.log.info({ order_id: order.id, amount: order.amount }, 'order created, payment requested');
    return reply.code(201).send(orderJson(order));
  });

  app.get<{ Params: { id: string } }>('/api/orders/:id', async (req, reply) => {
    const userId = userFromRequest(req, config.jwtSecret);
    if (!userId) return reply.code(401).send({ error: 'unauthorized' });
    if (!isUuid(req.params.id)) return reply.code(404).send({ error: 'not_found' });

    // Own orders only: someone else's order looks exactly like a missing one.
    const { rows: [order] } = await pool.query<Order>(
      'SELECT * FROM orders WHERE id = $1 AND user_id = $2', [req.params.id, userId]);
    if (!order) return reply.code(404).send({ error: 'not_found' });
    return reply.send(orderJson(order));
  });
}
