// Postgres helpers shared by every service. Each service makes its own pool,
// pointed at its own schema, so short table names mean that service's tables.

import { readFile } from 'node:fs/promises';
import pg from 'pg';

export function createPool(connectionString: string, max: number, schema: string): pg.Pool {
  return new pg.Pool({ connectionString, max, options: `-c search_path=${schema}` });
}

export async function withTransaction<T>(pool: pg.Pool, fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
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

// Runs a schema file. The advisory lock makes a second replica wait instead of
// creating the same tables at the same moment. Each service uses its own lock number.
export async function applySchema(pool: pg.Pool, sqlFile: URL, lockId: number): Promise<void> {
  const sql = await readFile(sqlFile, 'utf8');
  await withTransaction(pool, async (client) => {
    await client.query('SELECT pg_advisory_xact_lock($1)', [lockId]);
    await client.query(sql);
  });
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
