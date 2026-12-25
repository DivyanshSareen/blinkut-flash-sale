// Checkout's connection pool, pointed at the checkout schema, and the outbox insert.

import type pg from 'pg';
import { config } from './config.ts';
import { createPool, withTransaction as inTransaction, applySchema as runSchema } from '../../shared/db.ts';

export const pool = createPool(config.databaseUrl, config.dbPoolSize, 'checkout');

export function withTransaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  return inTransaction(pool, fn);
}

export function applySchema(): Promise<void> {
  return runSchema(pool, new URL('../schema.sql', import.meta.url), 2);
}

// Always called inside the same transaction as the state change it announces.
export async function insertOutbox(
  client: pg.PoolClient,
  event: { topic: string; key: string; type: string; data: object; correlationId: string | null },
): Promise<void> {
  await client.query(
    'INSERT INTO outbox (topic, key, type, correlation_id, data) VALUES ($1, $2, $3, $4, $5::jsonb)',
    [event.topic, event.key, event.type, event.correlationId, JSON.stringify(event.data)],
  );
}
