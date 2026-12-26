// Expiry sweeper: every second, hand back stock from holds that ran out.
// One hold per statement, until none are left. Doing many in one UPDATE ... FROM
// would return stock for only one of two holds on the same product.

import type { FastifyBaseLogger } from 'fastify';
import { pool } from './db.ts';
import { clearSoldOut } from './guard.ts';

// 1. Pick the oldest overdue open hold and lock it. SKIP LOCKED: if another sweeper
//    (a second replica) or eval setup holds that row, take the next one instead of waiting.
// 2. Mark it EXPIRED.
// 3. Move its qty from reserved back to available.
// 4. Write stock.changed to the outbox.
// All in one statement, so all of it happens or none of it does.
const SWEEP_ONE_SQL = `
WITH picked AS (
  SELECT id FROM reservations
  WHERE status IN ('HELD', 'PAYING') AND expires_at < now()
  ORDER BY expires_at
  LIMIT 1
  FOR UPDATE SKIP LOCKED
), expired AS (
  UPDATE reservations SET status = 'EXPIRED', updated_at = now()
  FROM picked
  WHERE reservations.id = picked.id
  RETURNING reservations.store_id, reservations.product_id, reservations.qty
), s AS (
  UPDATE stock
  SET available = stock.available + expired.qty, reserved = stock.reserved - expired.qty, version = stock.version + 1
  FROM expired
  WHERE stock.store_id = expired.store_id AND stock.product_id = expired.product_id
  RETURNING stock.store_id, stock.product_id, stock.available, stock.version
), o AS (
  INSERT INTO outbox (topic, key, type, version, data)
  SELECT 'inventory.events', store_id || ':' || product_id, 'stock.changed', version,
         jsonb_build_object('store_id', store_id, 'product_id', product_id,
                            'available', available, 'reason', 'expired')
  FROM s
)
SELECT store_id, product_id FROM s`;

export function startSweeper(log: FastifyBaseLogger): { stop: () => void } {
  let stopped = false;
  let timer: NodeJS.Timeout;

  async function tick(): Promise<void> {
    let expired = 0;
    try {
      while (!stopped) {
        const result = await pool.query(SWEEP_ONE_SQL);
        if (result.rowCount === 0) break;
        expired++;
        clearSoldOut(result.rows[0].store_id, result.rows[0].product_id); // stock came back
      }
    } catch (err) {
      // A deadlock with eval setup rolls back this one hold; the next tick tries again.
      log.warn({ err }, 'sweeper error');
    }
    if (expired > 0) log.info({ expired }, 'expired holds');
    // Schedule the next tick only after this one ends, so ticks never overlap.
    if (!stopped) timer = setTimeout(tick, 1000);
  }

  timer = setTimeout(tick, 1000);
  return {
    stop() {
      stopped = true;
      clearTimeout(timer);
    },
  };
}
