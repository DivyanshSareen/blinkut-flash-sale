// Runs a Redpanda consumer that hands each event (the outbox envelope) to handle().
// A failing event is tried 3 times, then logged and skipped, so one bad event never stops
// the rest. (Sending it to <topic>.dlq for a later replay comes with the dead-letter slice.)
// The offset is committed only after handle() returns, so a crash means the event comes
// again: handlers must be safe to repeat.

import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { log, sleep } from './log.ts';

export type Envelope = {
  event_id: string; type: string; schema_version: number; occurred_at: string;
  correlation_id: string | null; key: string; version: number | null; data: any;
};

export async function runConsumer(opts: {
  kafka: KafkaJS.Kafka;
  groupId: string;
  topic: string;
  fromBeginning: boolean;
  handle: (event: Envelope, partition: number, offset: string) => Promise<void>;
}): Promise<KafkaJS.Consumer> {
  const consumer = opts.kafka.consumer({ kafkaJS: { groupId: opts.groupId, fromBeginning: opts.fromBeginning } });
  await consumer.connect();
  await consumer.subscribe({ topics: [opts.topic] });
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const event: Envelope = JSON.parse(message.value!.toString());
      for (let attempt = 1; ; attempt++) {
        try {
          await opts.handle(event, partition, message.offset);
          return;
        } catch (err) {
          if (attempt >= 3) {
            log('error', 'event failed 3 times, skipped', { group: opts.groupId, event_id: event.event_id, type: event.type, err: String(err) });
            return;
          }
          log('warn', 'event failed, retrying', { group: opts.groupId, event_id: event.event_id, attempt, err: String(err) });
          await sleep(200 * attempt);
        }
      }
    },
  });
  return consumer;
}
