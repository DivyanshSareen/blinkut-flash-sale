// Recovery loop, every 2 seconds: finishes any order a crash or an unreachable
// inventory left halfway. Every step is a conditional update, so two replicas
// running this at once, or a webhook arriving meanwhile, change each order once.

import type { FastifyBaseLogger } from 'fastify';
import { pool } from './db.ts';
import { cancelUnpaidOrder, finishPaidOrder, releaseCancelledOrder, orderLog, type Order } from './orders.ts';

const BATCH = 100; // at most this many orders per step per tick

async function recoverOnce(log: FastifyBaseLogger): Promise<void> {
  // 1. Paid but not confirmed: the confirm call failed or the process died after PAID.
  //    The 2 s wait leaves the webhook's own confirm call alone.
  const paid = await pool.query<Order>(
    `SELECT * FROM orders WHERE status = 'PAID' AND updated_at < now() - interval '2 seconds'
      ORDER BY updated_at LIMIT ${BATCH}`);
  for (const order of paid.rows) await finishPaidOrder(order, orderLog(log, order));

  // 2. No payment answer in 120 s: cancel. Inventory gets the hold back in step 3.
  const stale = await pool.query<{ id: string }>(
    `SELECT id FROM orders WHERE status = 'PENDING_PAYMENT' AND created_at < now() - interval '120 seconds'
      ORDER BY created_at LIMIT ${BATCH}`);
  for (const { id } of stale.rows) {
    const cancelled = await cancelUnpaidOrder(id, 'payment_timeout');
    if (cancelled) orderLog(log, cancelled).info({ reason: 'payment_timeout' }, 'order cancelled');
  }

  // 3. Cancelled or refunded, but inventory has not taken the hold back yet.
  const unreleased = await pool.query<Order>(
    `SELECT * FROM orders WHERE status IN ('CANCELLED', 'REFUNDED') AND released_at IS NULL LIMIT ${BATCH}`);
  for (const order of unreleased.rows) await releaseCancelledOrder(order, orderLog(log, order));

  const total = paid.rowCount! + stale.rowCount! + unreleased.rowCount!;
  if (total > 0) log.info({ paid: paid.rowCount, timed_out: stale.rowCount, released: unreleased.rowCount }, 'recovery');
}

export function startRecovery(log: FastifyBaseLogger): { stop: () => void } {
  let stopped = false;
  let timer: NodeJS.Timeout;

  async function tick(): Promise<void> {
    try {
      await recoverOnce(log);
    } catch (err) {
      log.warn({ err }, 'recovery error'); // the next tick tries again
    }
    // The next tick starts only after this one ends, so ticks never overlap.
    if (!stopped) timer = setTimeout(tick, 2000);
  }

  timer = setTimeout(tick, 2000);
  return { stop: () => { stopped = true; clearTimeout(timer); } };
}
