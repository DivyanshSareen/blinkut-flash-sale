// Replay: rebuilds the catalog from scratch.
//   1. Delete every catalog key in Redis.
//   2. Read inventory.events from the very start with a throwaway consumer group,
//      applying each event exactly as the live consumer does.
//   3. Stop when every partition has reached the end it had when the replay began.
// The live consumer keeps running meanwhile; the version check in applyEvent makes sure
// the newest value wins whichever of the two writes last.
//
// Run: docker compose run --rm catalog node catalog/src/replay.ts

import { config } from './config.ts';
import { applyEvent, wipeCatalog } from './model.ts';
import { connectRedis, untilReady } from '../../shared/redis.ts';
import { createKafka } from '../../shared/kafka.ts';
import { runConsumer } from '../../shared/consumer.ts';
import { log, sleep } from '../../shared/log.ts';

const TOPIC = 'inventory.events';
const redis = connectRedis(config.redisUrl);
await untilReady(redis);
const kafka = createKafka(config.kafkaBrokers, 'catalog-replay');

// Where each partition ends right now: the replay is done when it reaches these.
const admin = kafka.admin();
await admin.connect();
const ends = new Map((await admin.fetchTopicOffsets(TOPIC)).map((p) => [p.partition, Number(p.high)]));
const remaining = new Set([...ends].filter(([, high]) => high > 0).map(([partition]) => partition));

const started = Date.now();
const deleted = await wipeCatalog(redis);
log('info', 'catalog wiped', { keys: deleted });

let applied = 0;
let events = 0;
const groupId = `catalog-replay-${Date.now()}`;
const consumer = await runConsumer({
  kafka,
  groupId,
  topic: TOPIC,
  fromBeginning: true,
  handle: async (event, partition, offset) => {
    events++;
    if (await applyEvent(redis, event)) applied++;
    if (Number(offset) + 1 >= ends.get(partition)!) remaining.delete(partition);
  },
});

while (remaining.size > 0) await sleep(100);
await consumer.disconnect();
await admin.deleteGroups([groupId]).catch(() => {}); // the throwaway group is not needed again
await admin.disconnect();
await redis.quit();
log('info', 'replay done', { events, applied, ms: Date.now() - started });
process.exit(0);
