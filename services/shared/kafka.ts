// Redpanda client setup shared by the relay and the workers.
// @confluentinc/kafka-javascript wraps librdkafka (the C client most Kafka tools use);
// its KafkaJS-style API keeps the code close to plain kafkajs.

import { KafkaJS } from '@confluentinc/kafka-javascript';

// Topics from DESIGN.md. 3 partitions each: messages with the same key always land in the
// same partition, so per-key order holds (store:product for stock and orders).
// write.caching=false: Redpanda confirms a message only once it is on disk. The relay marks
// a row sent on that confirmation, so a crash of the whole VM cannot lose a "sent" event.
const DURABLE = { name: 'write.caching', value: 'false' };
export const TOPICS: KafkaJS.ITopicConfig[] = [
  // Kept forever, so the catalog can be rebuilt by reading it from the start (replay).
  { topic: 'inventory.events', numPartitions: 3, configEntries: [DURABLE, { name: 'retention.ms', value: '-1' }] },
  { topic: 'orders.events', numPartitions: 3, configEntries: [DURABLE] },
  { topic: 'payments.commands', numPartitions: 3, configEntries: [DURABLE] },
  // Dead-letter topics: events a consumer gave up on, kept until someone replays them
  // (see consumer.ts and dlq-replay.ts). Same key, so one product's failures stay together.
  { topic: 'inventory.events.dlq', numPartitions: 3, configEntries: [DURABLE, { name: 'retention.ms', value: '-1' }] },
  { topic: 'orders.events.dlq', numPartitions: 3, configEntries: [DURABLE, { name: 'retention.ms', value: '-1' }] },
];

export function createKafka(brokers: string, clientId: string): KafkaJS.Kafka {
  return new KafkaJS.Kafka({
    kafkaJS: { brokers: brokers.split(','), clientId, logLevel: KafkaJS.logLevel.WARN },
  });
}

// Safe to call from every process at start: topics that already exist are left alone.
export async function ensureTopics(kafka: KafkaJS.Kafka): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: TOPICS });
  } finally {
    await admin.disconnect();
  }
}
