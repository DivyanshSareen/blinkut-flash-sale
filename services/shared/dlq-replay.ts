// Replays a dead-letter queue: sends each event in <topic>.dlq back to <topic>, so the
// consumer that gave up on it tries again (once whatever broke it is fixed).
//
// Run from any worker container, e.g.:
//   docker compose run --rm --no-deps notifier node shared/dlq-replay.ts orders.events
//
// - It reads <topic>.dlq up to where it ends now, then stops.
// - Its own consumer group (dlq-replay-<topic>) commits after each send, so each dead
//   letter is replayed once, even if the command runs twice.
// - The event goes back with its original key and event_id. Every consumer group of the
//   topic sees it again, which is safe: each is idempotent (by stock version or event_id),
//   so groups that handled it before skip it. If it fails again, it lands in the queue again.

import { createKafka, ensureTopics } from './kafka.ts';
import type { DeadLetter } from './consumer.ts';
import { log, sleep } from './log.ts';

const TOPICS = ['inventory.events', 'orders.events'];
const topic = process.argv[2];
if (!TOPICS.includes(topic)) {
  console.error(`usage: node shared/dlq-replay.ts <${TOPICS.join(' | ')}>`);
  process.exit(2);
}
const dlq = `${topic}.dlq`;
const groupId = `dlq-replay-${topic}`;

const brokers = process.env.KAFKA_BROKERS;
if (!brokers) throw new Error('KAFKA_BROKERS is not set');
const kafka = createKafka(brokers, 'dlq-replay');
await ensureTopics(kafka);

// Which partitions still have dead letters this group hasn't replayed, and where they end now.
const admin = kafka.admin();
await admin.connect();
const ends = new Map((await admin.fetchTopicOffsets(dlq)).map((p) => [p.partition, Number(p.high)]));
const [done] = await admin.fetchOffsets({ groupId, topics: [dlq] });
const remaining = new Set<number>();
for (const [partition, high] of ends) {
  const committed = Number(done?.partitions.find((p) => p.partition === partition)?.offset ?? -1);
  if (high > Math.max(committed, 0)) remaining.add(partition);
}
await admin.disconnect();

let replayed = 0;
if (remaining.size > 0) {
  const producer = kafka.producer({ kafkaJS: { acks: -1, idempotent: true } });
  await producer.connect();
  // Commit by hand, after each send: a crash can only mean one event is sent twice, which is safe.
  const consumer = kafka.consumer({ kafkaJS: { groupId, fromBeginning: true, autoCommit: false } });
  await consumer.connect();
  await consumer.subscribe({ topics: [dlq] });
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      if (!remaining.has(partition)) return; // reached where it ended when we started
      const letter: DeadLetter = JSON.parse(message.value!.toString());
      const value = letter.event ? JSON.stringify(letter.event) : letter.raw ?? '';
      await producer.send({ topic, messages: [{ key: message.key, value }] });
      await consumer.commitOffsets([{ topic: dlq, partition, offset: String(Number(message.offset) + 1) }]);
      replayed++;
      log('info', 'replayed', { topic, event_id: letter.event?.event_id, group: letter.group, error: letter.error });
      if (Number(message.offset) + 1 >= ends.get(partition)!) remaining.delete(partition);
    },
  });
  while (remaining.size > 0) await sleep(100);
  await consumer.disconnect();
  await producer.disconnect();
}

log('info', 'replay done', { topic, replayed });
process.exit(0);
