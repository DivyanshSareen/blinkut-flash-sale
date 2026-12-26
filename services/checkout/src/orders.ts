// Order state changes used by both the webhook and the recovery loop.
// Every change is "UPDATE ... WHERE status = <expected>", so running one twice,
// or from two places at once, changes the order at most once.

import type { FastifyBaseLogger } from 'fastify';
import { pool, withTransaction, insertOutbox } from './db.ts';
import { confirmReservation, releaseReservation } from './inventoryClient.ts';

export type Order = {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount: number;
  status: string;
  correlation_id: string | null;
};

// What clients see.
export function orderJson(o: Order) {
  return {
    id: o.id,
    status: o.status,
    reservation_id: o.reservation_id,
    store_id: o.store_id,
    product_id: o.product_id,
    qty: o.qty,
    amount: o.amount,
  };
}

// The functions below take a logger that already carries the order's correlation_id and
// order_id (see orderLog), so every line about an order can be found by either.
export function orderLog(log: FastifyBaseLogger, order: Order): FastifyBaseLogger {
  return log.child({ correlation_id: order.correlation_id, order_id: order.id });
}

// Saga steps 6 and 7 for a PAID order: ask inventory to confirm, then mark it CONFIRMED.
// If inventory cannot be reached, the order stays PAID and the recovery loop tries again.
export async function finishPaidOrder(order: Order, log: FastifyBaseLogger): Promise<void> {
  const answer = await confirmReservation(order.reservation_id, order.id, order.correlation_id);
  if (!answer) return;

  if (answer.status === 200) {
    const confirmed = await withTransaction(async (client) => {
      const res = await client.query(
        `UPDATE orders SET status = 'CONFIRMED', updated_at = now() WHERE id = $1 AND status = 'PAID'`, [order.id]);
      if (res.rowCount === 1) {
        await insertOutbox(client, {
          topic: 'orders.events', key: `${order.store_id}:${order.product_id}`, type: 'order.confirmed',
          correlationId: order.correlation_id,
          data: { order_id: order.id, user_id: order.user_id, store_id: order.store_id, product_id: order.product_id, qty: order.qty },
        });
      }
      return res.rowCount === 1;
    });
    if (confirmed) log.info('order confirmed'); // after the commit, so the line never claims more than happened
  } else if (answer.status === 409) {
    // Paid, but the hold expired (or was released) first: refund, never confirm.
    // Inventory already has the units back, so there is nothing left to release.
    const refunded = await withTransaction(async (client) => {
      const res = await client.query(
        `UPDATE orders SET status = 'REFUNDED', cancel_reason = 'hold_expired', released_at = now(), updated_at = now()
          WHERE id = $1 AND status = 'PAID'`, [order.id]);
      if (res.rowCount === 1) {
        await insertOutbox(client, {
          topic: 'payments.commands', key: order.id, type: 'payment.refund_requested', correlationId: order.correlation_id,
          data: { order_id: order.id, amount: order.amount, reason: 'hold_expired' },
        });
        await insertOutbox(client, {
          topic: 'orders.events', key: `${order.store_id}:${order.product_id}`, type: 'order.cancelled',
          correlationId: order.correlation_id,
          data: { order_id: order.id, user_id: order.user_id, reason: 'hold_expired' },
        });
      }
      return res.rowCount === 1;
    });
    if (refunded) log.warn('hold expired before confirm, refund requested');
  } else {
    log.warn({ status: answer.status, body: answer.body }, 'unexpected answer to confirm');
  }
}

// PENDING_PAYMENT -> CANCELLED, with the order.cancelled event in the same transaction.
// Returns the order if this call cancelled it.
export async function cancelUnpaidOrder(orderId: string, reason: string): Promise<Order | null> {
  return withTransaction(async (client) => {
    const { rows } = await client.query(
      `UPDATE orders SET status = 'CANCELLED', cancel_reason = $2, updated_at = now()
        WHERE id = $1 AND status = 'PENDING_PAYMENT' RETURNING *`, [orderId, reason]);
    const order: Order | undefined = rows[0];
    if (!order) return null;
    await insertOutbox(client, {
      topic: 'orders.events', key: `${order.store_id}:${order.product_id}`, type: 'order.cancelled',
      correlationId: order.correlation_id,
      data: { order_id: order.id, user_id: order.user_id, reason },
    });
    return order;
  });
}

// Hand a cancelled order's hold back to inventory. Recorded only on a final answer, so the
// recovery loop keeps retrying anything else (inventory down, or 400/401 from a bad deploy
// such as a wrong SERVICE_TOKEN, which a later fix of the setting will clear).
//   200: released now, or already released, or the sweeper expired it: the stock is back.
//   404: inventory has no such reservation: nothing to give back.
//   409: the hold is in a state release cannot change (should not happen): logged, not retried.
export async function releaseCancelledOrder(order: Order, log: FastifyBaseLogger): Promise<void> {
  const answer = await releaseReservation(order.reservation_id, order.id, order.correlation_id);
  if (!answer) return; // inventory unreachable: the recovery loop tries again
  if (![200, 404, 409].includes(answer.status)) {
    log.warn({ status: answer.status, body: answer.body }, 'release refused, will retry');
    return;
  }
  if (answer.status !== 200) log.warn({ status: answer.status, body: answer.body }, 'unexpected answer to release');
  else log.info('hold released');
  await pool.query('UPDATE orders SET released_at = now() WHERE id = $1 AND released_at IS NULL', [order.id]);
}
