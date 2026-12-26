// Redis client setup shared by the catalog and inventory.
// Redis is a helper, never the source of truth, so when it is down every command must fail
// at once instead of waiting: disableOfflineQueue makes commands sent while disconnected
// throw immediately (by default they would queue until Redis came back), and withTimeout
// caps a command that hangs on a slow Redis.

import { createClient } from 'redis';

export function connectRedis(url: string) {
  const client = createClient({
    url,
    disableOfflineQueue: true,
    socket: { connectTimeout: 2000, reconnectStrategy: (retries) => Math.min(100 * retries, 2000) },
  });
  client.on('error', () => {}); // it reconnects on its own; callers see failed commands
  // Not awaited: the service starts and serves even if Redis is down; this keeps retrying.
  client.connect().catch(() => {});
  return client;
}

export type Redis = ReturnType<typeof connectRedis>;

export function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  return Promise.race([
    promise,
    new Promise<T>((_, reject) => setTimeout(() => reject(new Error(`redis timeout after ${ms} ms`)), ms)),
  ]);
}

// For consumers: an event must never be skipped just because Redis is briefly away, so
// wait for it to come back before applying. (Skipping is only for events that keep failing.)
export async function untilReady(client: Redis): Promise<void> {
  while (!client.isReady) await new Promise((resolve) => setTimeout(resolve, 200));
}
