// The Postgres connection pool, schema setup, and a transaction helper.

import { readFile } from 'node:fs/promises';
import pg from 'pg';
import { config } from './config.ts';

export const pool = new pg.Pool({
  connectionString: config.databaseUrl,
  max: config.dbPoolSize,
  // Unqualified table names in our SQL mean inventory.<table>.
  options: '-c search_path=inventory',
});

// Runs schema.sql. The advisory lock makes a second replica wait instead of
// creating the same tables at the same moment.
export async function applySchema(): Promise<void> {
  const sql = await readFile(new URL('../schema.sql', import.meta.url), 'utf8');
  await withTransaction(async (client) => {
    await client.query('SELECT pg_advisory_xact_lock(1)');
    await client.query(sql);
  });
}

export async function withTransaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

// Postgres ends one transaction of a deadlock with code 40P01. Running it again is safe
// because the whole transaction was rolled back.
// onRetry lets the caller log each retry, so we can see the path is really used.
export async function retryOnDeadlock<T>(
  fn: () => Promise<T>,
  onRetry: (attempt: number) => void,
  attempts = 5,
): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn();
    } catch (err) {
      const isDeadlock = (err as { code?: string }).code === '40P01';
      if (!isDeadlock || attempt >= attempts) throw err;
      onRetry(attempt);
    }
  }
}
