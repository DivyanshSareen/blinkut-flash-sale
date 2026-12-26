// The catalog read model in Redis, built only from inventory.events.
//
//   catalog:store:<store>              set of product ids in the store
//   catalog:product:<store>:<product>  hash: name, price, product_version, available, stock_version
//
// Ids are URL-encoded inside keys, so a ":" in an id cannot make two keys collide.
// Postgres decides stock; this is a copy for reading, and it can be rebuilt by replay.

import { createClient } from 'redis';
import type { Envelope } from '../../shared/consumer.ts';

export function connectRedis(url: string) {
  const client = createClient({ url });
  client.on('error', () => {}); // reconnects on its own; callers see failed commands
  return client;
}

export type Redis = ReturnType<typeof connectRedis>;

const storeKey = (store: string) => `catalog:store:${encodeURIComponent(store)}`;
const productKey = (store: string, product: string) =>
  `catalog:product:${encodeURIComponent(store)}:${encodeURIComponent(product)}`;

// Compare-and-set in one step inside Redis: write the fields only if this event's version
// is newer than the one stored. Repeats, out-of-order events and two catalog consumers
// (or the live consumer and a replay) are all harmless: the newest version always wins.
//   KEYS[1] product hash, KEYS[2] store set
//   ARGV[1] version field name, ARGV[2] version, ARGV[3] product id, ARGV[4..] field, value pairs
const SET_IF_NEWER = `
local current = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '-1')
if tonumber(ARGV[2]) <= current then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2], unpack(ARGV, 4))
redis.call('SADD', KEYS[2], ARGV[3])
return 1`;

// Returns true if the event changed the catalog, false if it was older than what we have.
export async function applyEvent(redis: Redis, event: Envelope): Promise<boolean> {
  const { store_id: store, product_id: product } = event.data;
  const keys = [productKey(store, product), storeKey(store)];
  let args: string[];
  if (event.type === 'stock.changed') {
    args = ['stock_version', String(event.version), product, 'available', String(event.data.available)];
  } else if (event.type === 'product.upserted') {
    args = ['product_version', String(event.version), product, 'name', event.data.name, 'price', String(event.data.price)];
  } else {
    return false; // not an event the catalog uses
  }
  return (await redis.eval(SET_IF_NEWER, { keys, arguments: args })) === 1;
}

export type Product = { store_id: string; product_id: string; name: string; price: number; available: number };

// Every product of a store that has both its details and its stock, sorted by id.
export async function readStore(redis: Redis, store: string): Promise<Product[]> {
  const ids = await redis.sMembers(storeKey(store));
  const hashes = await Promise.all(ids.map((id) => redis.hGetAll(productKey(store, id))));
  const items: Product[] = [];
  ids.forEach((id, i) => {
    const h = hashes[i];
    if (h.name === undefined || h.available === undefined) return; // the other event has not arrived yet
    items.push({ store_id: store, product_id: id, name: h.name, price: Number(h.price), available: Number(h.available) });
  });
  return items.sort((a, b) => (a.product_id < b.product_id ? -1 : a.product_id > b.product_id ? 1 : 0));
}

// Deletes every catalog key, for a replay. SCAN walks the keys in small steps instead of
// blocking Redis the way KEYS would.
export async function wipeCatalog(redis: Redis): Promise<number> {
  let deleted = 0;
  for await (const keys of redis.scanIterator({ MATCH: 'catalog:*', COUNT: 500 })) {
    if (keys.length) deleted += await redis.del(keys);
  }
  return deleted;
}
