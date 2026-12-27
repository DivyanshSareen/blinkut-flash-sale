// Runs a Redpanda consumer that hands each event (the outbox envelope) to handle().
// A failing event is tried 3 times. Then it goes to <topic>.dlq (the dead-letter queue)
// with why it failed, and the consumer moves on, so one bad event never blocks the rest.
// A message that isn't JSON can never succeed, so it goes there at once.
// The offset is committed only after handle() returns or the dead-letter write succeeds,
// so a crash means the event comes again: handlers must be safe to repeat.
// dlq-replay.ts sends dead-lettered events back to their topic.

import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { log, sleep } from './log.ts';

export type Envelope = {
  event_id: string; type: string; schema_version: number; occurred_at: string;
  correlation_id: string | null; key: string; version: number | null; data: any;
};

// What a dead-letter message holds: the original event untouched (or its raw text, if it
// wasn't JSON), where it came from, and why it failed.
export type DeadLetter = {
  event: Envelope | null; raw: string | null; topic: string; partition: number; offset: string;
  group: string; error: string; attempts: number; failed_at: string;
};

export async function runConsumer(opts: {
  kafka: KafkaJS.Kafka;
  groupId: string;
  topic: string;
  fromBeginning: boolean;
  handle: (event: Envelope, partition: number, offset: string) => Promise<void>;
}): Promise<KafkaJS.Consumer> {
  const producer = opts.kafka.producer({ kafkaJS: { acks: -1, idempotent: true } });
  await producer.connect();

  // If this write fails it throws, the offset isn't committed, and the event comes again.
  async function deadLetter(letter: DeadLetter, key: Buffer | null): Promise<void> {
    await producer.send({ topic: `${opts.topic}.dlq`, messages: [{ key, value: JSON.stringify(letter) }] });
    log('error', 'event sent to the dead-letter queue', {
      group: opts.groupId, topic: opts.topic, event_id: letter.event?.event_id, type: letter.event?.type,
      attempts: letter.attempts, err: letter.error, correlation_id: letter.event?.correlation_id,
    });
  }

  const consumer = opts.kafka.consumer({ kafkaJS: { groupId: opts.groupId, fromBeginning: opts.fromBeginning } });
  await consumer.connect();
  await consumer.subscribe({ topics: [opts.topic] });
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const where = { topic: opts.topic, partition, offset: message.offset, group: opts.groupId };
      const text = message.value?.toString() ?? '';
      let event: Envelope;
      try {
        event = JSON.parse(text);
      } catch (err) {
        await deadLetter({ event: null, raw: text, ...where, error: String(err), attempts: 0, failed_at: new Date().toISOString() }, message.key);
        return;
      }

      for (let attempt = 1; ; attempt++) {
        try {
          await opts.handle(event, partition, message.offset);
          return;
        } catch (err) {
          if (attempt >= 3) {
            await deadLetter({ event, raw: null, ...where, error: String(err), attempts: attempt, failed_at: new Date().toISOString() }, message.key);
            return;
          }
          log('warn', 'event failed, retrying', { group: opts.groupId, event_id: event.event_id, attempt, err: String(err) });
          await sleep(200 * attempt);
        }
      }
    },
  });

  return consumer; // the dead-letter producer closes when the process exits
}
