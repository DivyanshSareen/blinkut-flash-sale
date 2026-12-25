// Inventory's connection pool, pointed at the inventory schema.

import type pg from 'pg';
import { config } from './config.ts';
import { createPool, withTransaction as inTransaction, applySchema as runSchema } from '../../shared/db.ts';

export { retryOnDeadlock } from '../../shared/db.ts';

export const pool = createPool(config.databaseUrl, config.dbPoolSize, 'inventory');

export function withTransaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  return inTransaction(pool, fn);
}

export function applySchema(): Promise<void> {
  return runSchema(pool, new URL('../schema.sql', import.meta.url), 1);
}
