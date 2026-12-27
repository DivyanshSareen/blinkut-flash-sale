// Spike protection for reserve (DESIGN.md, "Spike protection and caching"): checks that turn
// away requests which cannot succeed, before they reach Postgres. None of them decides
// stock; Postgres alone does. They only say "not now" (429) or "sold out" early (409).
//
// Checks 1-3 use Redis. If Redis is down or slow they are skipped and reserve goes on to
// the write cap and Postgres, which are always there.

import { config } from './config.ts';
import { connectRedis, withTimeout } from '../../shared/redis.ts';

const redis = connectRedis(config.redisUrl);
const REDIS_TIMEOUT_MS = 100;

// Ids are URL-encoded inside keys, so a ":" in an id cannot make two keys collide.
const enc = encodeURIComponent;
const soldOutKey = (store: string, product: string) => `soldout:${enc(store)}:${enc(product)}`;
const roomKey = (store: string, product: string) => `wr:${enc(store)}:${enc(product)}`;
const ticketsKey = (store: string, product: string) => `wr:${enc(store)}:${enc(product)}:tickets`;

// 1. Rate limit, per user: a token bucket holding RATE_LIMIT_PER_SEC tokens, refilled at
//    that many per second. Each reserve takes one; an empty bucket means 429. Unlike a
//    fixed one-second window, a burst across a second boundary cannot get twice through.
//    Runs inside Redis in one step, using Redis's clock, so every replica agrees.
const TOKEN_BUCKET = `
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local cap = tonumber(ARGV[1])
local b = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(b[1]) or cap
local at = tonumber(b[2]) or now
tokens = math.min(cap, tokens + (now - at) * cap / 1000)
local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'at', now)
redis.call('PEXPIRE', KEYS[1], 2000)
return allowed`;

// 3. Waiting room, per product. A user's first request gets the next ticket. "Now serving"
//    starts at the burst size, rises at a fixed rate, and never gets more than one burst
//    ahead of the last ticket issued, so after a quiet spell newcomers pass at once.
//    Returns { ticket, serving }; the user passes when ticket <= serving.
//    KEYS[1] room hash (next, serving, at), KEYS[2] user -> ticket; ARGV user, burst, rate.
const WAITING_ROOM = `
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local burst = tonumber(ARGV[2])
local rate = tonumber(ARGV[3])
local ticket = tonumber(redis.call('HGET', KEYS[2], ARGV[1]))
if not ticket then
  ticket = redis.call('HINCRBY', KEYS[1], 'next', 1)
  redis.call('HSET', KEYS[2], ARGV[1], ticket)
end
local last = tonumber(redis.call('HGET', KEYS[1], 'next'))
local serving = tonumber(redis.call('HGET', KEYS[1], 'serving')) or burst
local at = tonumber(redis.call('HGET', KEYS[1], 'at')) or now
serving = math.min(serving + (now - at) * rate / 1000, last + burst)
redis.call('HSET', KEYS[1], 'serving', serving, 'at', now)
redis.call('PEXPIRE', KEYS[1], 3600000)
redis.call('PEXPIRE', KEYS[2], 3600000)
return { ticket, math.floor(serving) }`;

export type Verdict =
  | { ok: true }
  | { ok: false; status: 409 | 429; retryAfter?: number; body: Record<string, unknown> };

type Refusal = Extract<Verdict, { ok: false }>;

// Checks 1-3, one function each, so reserve-nearest can use them separately. Each answers
// a refusal, or null to go on. Any Redis failure means null: better to let a request
// through to the write cap than to refuse it because a helper is down.

// 1. Rate limit.
export async function rateLimit(userId: string): Promise<Refusal | null> {
  if (!redis.isReady) return null;
  try {
    const allowed = await withTimeout(
      redis.eval(TOKEN_BUCKET, { keys: [`rl:${enc(userId)}`], arguments: [String(config.rateLimitPerSec)] }),
      REDIS_TIMEOUT_MS);
    return allowed === 1 ? null : { ok: false, status: 429, retryAfter: 1, body: { error: 'rate_limited' } };
  } catch {
    return null;
  }
}

// 2. Sold-out flag: set by the last unit's reserve, for 1 second. 409 without Postgres.
export async function soldOutFlag(store: string, product: string): Promise<Refusal | null> {
  if (!redis.isReady) return null;
  try {
    const set = await withTimeout(redis.exists(soldOutKey(store, product)), REDIS_TIMEOUT_MS);
    return set ? { ok: false, status: 409, body: { error: 'sold_out' } } : null;
  } catch {
    return null;
  }
}

// 3. Waiting room.
export async function waitingRoom(userId: string, store: string, product: string): Promise<Refusal | null> {
  if (!redis.isReady) return null;
  try {
    const [ticket, serving] = (await withTimeout(
      redis.eval(WAITING_ROOM, {
        keys: [roomKey(store, product), ticketsKey(store, product)],
        arguments: [userId, String(config.waitingRoomBurst), String(config.waitingRoomRate)],
      }),
      REDIS_TIMEOUT_MS)) as [number, number];
    if (ticket <= serving) return null;
    const position = ticket - serving;
    const retryAfter = Math.max(1, Math.ceil(position / config.waitingRoomRate));
    return { ok: false, status: 429, retryAfter, body: { error: 'waiting_room', position, retry_after: retryAfter } };
  } catch {
    return null;
  }
}

// Checks 1-3 in order, for /api/cart/reserve.
export async function redisChecks(userId: string, store: string, product: string): Promise<Verdict> {
  return (await rateLimit(userId)) ?? (await soldOutFlag(store, product)) ?? (await waitingRoom(userId, store, product)) ?? { ok: true };
}

// Best effort: if Redis is down the flag simply is not set (or not cleared, and its
// 1-second lifetime ends it). Never fails the request.
export function setSoldOut(store: string, product: string): void {
  if (redis.isReady) redis.set(soldOutKey(store, product), '1', { PX: 1000 }).catch(() => {});
}

export function clearSoldOut(store: string, product: string): void {
  if (redis.isReady) redis.del(soldOutKey(store, product)).catch(() => {});
}

// Eval setup starts a product over: no sold-out flag, an empty waiting room.
export async function resetProductGuards(store: string, product: string): Promise<void> {
  if (!redis.isReady) return;
  await withTimeout(redis.del([soldOutKey(store, product), roomKey(store, product), ticketsKey(store, product)]), 500)
    .catch(() => {});
}

// 4. Write cap: at most WRITE_CAP reserve statements run at once in this process. Up to
//    WRITE_QUEUE more wait their turn, each for at most WRITE_WAIT_MS; beyond that the
//    caller gets 429. This keeps a spike from piling thousands of requests onto Postgres.
let running = 0;
const waiting: Array<{ go: (ok: boolean) => void; timer: NodeJS.Timeout }> = [];

export function acquireWriteSlot(): Promise<boolean> {
  if (running < config.writeCap) {
    running++;
    return Promise.resolve(true);
  }
  if (waiting.length >= config.writeQueue) return Promise.resolve(false);
  return new Promise((resolve) => {
    const entry = {
      go: resolve,
      timer: setTimeout(() => {
        waiting.splice(waiting.indexOf(entry), 1);
        resolve(false); // waited too long: 429
      }, config.writeWaitMs),
    };
    waiting.push(entry);
  });
}

export function releaseWriteSlot(): void {
  const next = waiting.shift();
  if (next) {
    clearTimeout(next.timer);
    next.go(true); // the slot passes straight to the next in line; running stays the same
  } else {
    running--;
  }
}
