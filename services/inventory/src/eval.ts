// POST /api/eval/setup: the judges' seeding endpoint. Only exists when EVAL_MODE=true.

import { randomUUID } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import { config } from './config.ts';
import { resetProductGuards } from './guard.ts';
import { withTransaction, retryOnDeadlock } from './db.ts';
import { signToken } from '../../shared/auth.ts';
import { connectRedis, withTimeout } from '../../shared/redis.ts';
import { asObject, correlationId, isId, isIntInRange } from '../../shared/validate.ts';

const DEFAULT_PRICE_PAISE = 9900;
const MAX_STOCK = 1_000_000;
// The brief mentions 50,000 units; leave room for a judge seeding one user per unit, twice over.
const MAX_USERS = 100_000;

const redis = connectRedis(config.redisUrl);
const CATALOG_WAIT_MS = 2000;

// One transaction, in this order:
//   1. create the product and stock rows if missing (an existing name and price are kept)
//   2. lock the stock row
//   3. release old HELD and PAYING reservations
//   4. set available = stock, reserved = 0, sold = 0, raise the version
//   5. write product.upserted and stock.changed to the outbox
// Locking the stock row before touching reservations means anyone who changes this
// product's stock (reserve, sweeper) waits for us, or we wait for them.
async function resetProduct(storeId: string, productId: string, stock: number, corrId: string): Promise<number> {
  return withTransaction(async (client) => {
    const ids = [storeId, productId];

    await client.query(
      `INSERT INTO products (store_id, product_id, name, price) VALUES ($1, $2, $2, $3)
       ON CONFLICT DO NOTHING`,
      [...ids, DEFAULT_PRICE_PAISE],
    );
    await client.query(
      `INSERT INTO stock (store_id, product_id, available, reserved, sold, seeded) VALUES ($1, $2, 0, 0, 0, 0)
       ON CONFLICT DO NOTHING`,
      ids,
    );

    await client.query('SELECT 1 FROM stock WHERE store_id = $1 AND product_id = $2 FOR UPDATE', ids);

    await client.query(
      `UPDATE reservations SET status = 'RELEASED', updated_at = now()
       WHERE store_id = $1 AND product_id = $2 AND status IN ('HELD', 'PAYING')`,
      ids,
    );

    const { rows: [stockRow] } = await client.query(
      `UPDATE stock SET available = $3, reserved = 0, sold = 0, seeded = $3, version = version + 1
       WHERE store_id = $1 AND product_id = $2
       RETURNING available, version`,
      [...ids, stock],
    );
    const { rows: [product] } = await client.query(
      'SELECT name, price FROM products WHERE store_id = $1 AND product_id = $2',
      ids,
    );

    await client.query(
      `INSERT INTO outbox (topic, key, type, version, correlation_id, data) VALUES
         ('inventory.events', $1, 'product.upserted', $2, $3, $4::jsonb),
         ('inventory.events', $1, 'stock.changed',    $2, $3, $5::jsonb)`,
      [
        `${storeId}:${productId}`,
        stockRow.version,
        corrId,
        JSON.stringify({ store_id: storeId, product_id: productId, name: product.name, price: product.price }),
        JSON.stringify({ store_id: storeId, product_id: productId, available: stockRow.available, reason: 'eval_setup' }),
      ],
    );
    return Number(stockRow.version);
  });
}

// The catalog is filled from events, so it trails setup by a moment. A judge's test may
// list products the moment setup returns, so wait (at most 2 s) until the catalog in Redis
// has both events of this setup. This uses the catalog's key format from catalog/src/model.ts.
// If Redis is slow or down, stop waiting: setup has already worked, and the catalog catches up.
async function waitForCatalog(storeId: string, productId: string, version: number): Promise<boolean> {
  const key = `catalog:product:${encodeURIComponent(storeId)}:${encodeURIComponent(productId)}`;
  const deadline = Date.now() + CATALOG_WAIT_MS;
  while (Date.now() < deadline) {
    try {
      const [productVersion, stockVersion] = await withTimeout(redis.hmGet(key, ['product_version', 'stock_version']), 200);
      if (Number(productVersion) >= version && Number(stockVersion) >= version) return true;
    } catch {
      return false;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  return false;
}

export function registerEvalRoutes(app: FastifyInstance): void {
  app.post('/api/eval/setup', async (req, reply) => {
    if (!config.evalMode) return reply.code(404).send({ error: 'not_found' });

    const body = asObject(req.body);
    if (
      !body ||
      !isId(body.store_id) ||
      !isId(body.product_id) ||
      !isIntInRange(body.stock, 0, MAX_STOCK) ||
      !isIntInRange(body.users, 0, MAX_USERS)
    ) {
      return reply.code(400).send({ error: 'invalid_input' });
    }
    const { store_id, product_id, stock, users } = body;

    const version = await retryOnDeadlock(
      () => resetProduct(store_id, product_id, stock, correlationId(req)),
      (attempt) => req.log.warn({ attempt, store_id, product_id }, 'eval setup deadlocked, retrying'),
    );
    await resetProductGuards(store_id, product_id); // no stale sold-out flag or queue
    if (!(await waitForCatalog(store_id, product_id, version))) {
      req.log.warn({ store_id, product_id, version }, 'catalog not up to date yet, replying anyway');
    }

    const created = Array.from({ length: users }, () => {
      const id = randomUUID();
      return { id, token: signToken(id, config.jwtSecret) };
    });
    return reply.code(200).send({ users: created });
  });
}
