// POST /api/payments/webhook: saga steps 4 and 5 from DESIGN.md.
// Providers name fields differently, so the parser accepts the common spellings
// and refuses (400) any outcome it does not recognise, rather than guessing.

import { createHash } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { config } from './config.ts';
import { pool, withTransaction, insertOutbox } from './db.ts';
import { finishPaidOrder, releaseCancelledOrder, type Order } from './orders.ts';
import { verifySignature } from './signature.ts';
import { asObject, isUuid } from '../../shared/validate.ts';

const SUCCESS = new Set(['payment.succeeded', 'payment_succeeded', 'payment.success', 'succeeded', 'success',
  'paid', 'payment.paid', 'captured', 'payment.captured', 'completed']);
const FAILURE = new Set(['payment.failed', 'payment_failed', 'failed', 'failure', 'declined', 'payment.declined',
  'canceled', 'cancelled', 'payment.canceled', 'payment.cancelled']);

type PaymentEvent = {
  eventId: string; outcome: 'success' | 'failure'; orderId?: string; reservationId?: string; amount?: unknown;
};

function outcomeOf(value: unknown): 'success' | 'failure' | null {
  if (typeof value !== 'string') return null;
  const v = value.toLowerCase();
  return SUCCESS.has(v) ? 'success' : FAILURE.has(v) ? 'failure' : null;
}

// Returns null when the outcome is missing or unknown.
export function normalizeEvent(body: Record<string, unknown>, raw: Buffer): PaymentEvent | null {
  const data = asObject(body.data) ?? {};
  let outcome: 'success' | 'failure' | null = null;
  for (const field of ['type', 'status', 'event', 'outcome']) {
    outcome = outcomeOf(body[field]) ?? outcomeOf(data[field]);
    if (outcome) break;
  }
  if (!outcome) return null;

  const id = body.event_id ?? body.id;
  // No event id: the hash of the body still makes an exact repeat recognisable.
  const eventId = typeof id === 'string' && id.length > 0 && id.length <= 200
    ? id : createHash('sha256').update(raw).digest('hex');

  const orderId = body.order_id ?? data.order_id;
  const reservationId = body.reservation_id ?? data.reservation_id;
  return {
    eventId,
    outcome,
    amount: body.amount ?? data.amount,
    orderId: isUuid(orderId) ? orderId : undefined,
    reservationId: isUuid(reservationId) ? reservationId : undefined,
  };
}

export async function registerWebhookRoutes(app: FastifyInstance): Promise<void> {
  // A plugin of its own, so the raw-body parser below applies to this route only.
  await app.register(async (scope) => {
    scope.removeAllContentTypeParsers();
    scope.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));

    scope.post('/api/payments/webhook', async (req, reply) => {
      const raw = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
      if (!verifySignature(req.headers['x-signature'], raw, config.webhookSecret)) {
        return reply.code(401).send({ error: 'invalid_signature' });
      }

      let body: Record<string, unknown> | null = null;
      try { body = asObject(JSON.parse(raw.toString('utf8'))); } catch { /* handled below */ }
      if (!body) return reply.code(400).send({ error: 'invalid_json' });

      const event = normalizeEvent(body, raw);
      if (!event) return reply.code(400).send({ error: 'unknown_outcome' });

      const { rows: [found] } = event.orderId
        ? await pool.query<Order>('SELECT * FROM orders WHERE id = $1', [event.orderId])
        : event.reservationId
          ? await pool.query<Order>('SELECT * FROM orders WHERE reservation_id = $1', [event.reservationId])
          : { rows: [] as Order[] };
      if (!found) return reply.code(404).send({ error: 'order_not_found' });
      // From here on, log under the order's own correlation ID: the provider doesn't know it.
      const log = req.server.log.child({ correlation_id: found.correlation_id, order_id: found.id });
      log.info({ outcome: event.outcome, event_id: event.eventId }, 'payment webhook received');

      // Amount check. Checkout sets the amount itself (price from Postgres, in payment.requested)
      // and the client never sends one, so a provider's signed success should always match.
      // A mismatch means a bug or a partial capture: refuse it and change nothing. The event is
      // not recorded, so a corrected one is still accepted; with none, the 120 s timeout cancels.
      // No amount field at all: the signed success is trusted.
      if (event.outcome === 'success' && event.amount !== undefined && event.amount !== found.amount) {
        log.warn({ expected: found.amount, got: event.amount }, 'webhook amount mismatch');
        return reply.code(400).send({ error: 'amount_mismatch' });
      }

      // Step 4 in one transaction: record the event, then change the order only from the expected status.
      // Two copies of one event: the second waits on the event_id key, then finds it taken and does nothing.
      const result = await withTransaction(async (client) => {
        const seen = await client.query(
          'INSERT INTO webhook_events (event_id, order_id, outcome) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING',
          [event.eventId, found.id, event.outcome]);
        if (seen.rowCount === 0) return { next: 'none' as const };

        if (event.outcome === 'success') {
          const paid = await client.query<Order>(
            `UPDATE orders SET status = 'PAID', updated_at = now() WHERE id = $1 AND status = 'PENDING_PAYMENT' RETURNING *`,
            [found.id]);
          if (paid.rows[0]) return { next: 'finish' as const, order: paid.rows[0] };

          // Money arrived after we cancelled (failure, timeout): give it back.
          const refunded = await client.query<Order>(
            `UPDATE orders SET status = 'REFUNDED', updated_at = now() WHERE id = $1 AND status = 'CANCELLED' RETURNING *`,
            [found.id]);
          if (refunded.rows[0]) {
            await insertOutbox(client, {
              topic: 'payments.commands', key: found.id, type: 'payment.refund_requested',
              correlationId: found.correlation_id,
              data: { order_id: found.id, amount: found.amount, reason: 'paid_after_cancel' },
            });
            return { next: 'refunded' as const };
          }
          return { next: 'none' as const };
        }

        const cancelled = await client.query<Order>(
          `UPDATE orders SET status = 'CANCELLED', cancel_reason = 'payment_failed', updated_at = now()
            WHERE id = $1 AND status = 'PENDING_PAYMENT' RETURNING *`,
          [found.id]);
        if (!cancelled.rows[0]) return { next: 'none' as const };
        await insertOutbox(client, {
          topic: 'orders.events', key: `${found.store_id}:${found.product_id}`, type: 'order.cancelled',
          correlationId: found.correlation_id,
          data: { order_id: found.id, user_id: found.user_id, reason: 'payment_failed' },
        });
        return { next: 'release' as const, order: cancelled.rows[0] };
      });

      // Step 5, after the commit. If inventory is down this leaves the order PAID or
      // CANCELLED-unreleased, and the recovery loop finishes it.
      // Logged after the commit, so a line never claims more than happened.
      if (result.next === 'refunded') log.warn('paid after cancel, refund requested');
      if (result.next === 'finish') await finishPaidOrder(result.order, log);
      if (result.next === 'release') {
        log.info({ reason: 'payment_failed' }, 'order cancelled');
        await releaseCancelledOrder(result.order, log);
      }
      return reply.send({ received: true });
    });
  });
}
