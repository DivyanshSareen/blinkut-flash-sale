// Payment mock: stands in for a payment provider. It reads payment.requested from
// payments.commands, waits a moment, and posts a signed webhook through the public
// gateway, exactly as a real provider would.
//
// - The webhook's event id is derived from the order id, so if the same request arrives
//   twice (the relay delivers at least once) checkout sees the same event id and ignores it.
// - Success or failure is also derived from the order id, so a repeat gives the same answer.
// - Orders in stores whose id starts with PAYMENT_MOCK_SKIP_PREFIX are never paid: our own
//   tests use such stores when they send webhooks themselves or wait for a timeout.

import { createHash, createHmac } from 'node:crypto';
import { createKafka, ensureTopics } from '../../shared/kafka.ts';
import { log, sleep } from '../../shared/log.ts';

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

const webhookUrl = required('WEBHOOK_URL');
const webhookSecret = required('WEBHOOK_SECRET');
const delayMs = Number(process.env.PAYMENT_DELAY_MS ?? 200);
const failureRate = Number(process.env.PAYMENT_FAILURE_RATE ?? 0); // 0 on the live link
const skipPrefix = process.env.PAYMENT_MOCK_SKIP_PREFIX ?? '';

// A number in [0, 1) that is always the same for the same order.
function fractionOf(orderId: string): number {
  return createHash('sha256').update(orderId).digest().readUInt32BE(0) / 2 ** 32;
}

async function sendWebhook(orderId: string, amount: number, correlationId: string | null): Promise<void> {
  const ids = { order_id: orderId, correlation_id: correlationId }; // on every log line, for tracing
  const type = fractionOf(orderId) < failureRate ? 'payment.failed' : 'payment.succeeded';
  const raw = JSON.stringify({ event_id: `mock-${orderId}`, type, order_id: orderId, amount });

  // Like real providers: retry on no answer or a 5xx, with growing waits. After that the
  // order is left to checkout's 120 s timeout.
  for (const [attempt, waitMs] of [500, 1000, 2000, 0].entries()) {
    const t = Math.floor(Date.now() / 1000); // signed fresh each try, so retries are never stale
    const signature = createHmac('sha256', webhookSecret).update(`${t}.${raw}`).digest('hex');
    try {
      const res = await fetch(webhookUrl, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-signature': `t=${t},v1=${signature}` },
        body: raw,
        signal: AbortSignal.timeout(5000),
      });
      if (res.status < 500) {
        log(res.ok ? 'info' : 'warn', 'webhook sent', { ...ids, type, status: res.status });
        return;
      }
      log('warn', 'webhook got a 5xx', { ...ids, status: res.status, attempt });
    } catch (err) {
      log('warn', 'webhook failed', { ...ids, err: String(err), attempt });
    }
    if (waitMs) await sleep(waitMs);
  }
  log('error', 'webhook gave up', ids);
}

const kafka = createKafka(required('KAFKA_BROKERS'), 'payment-mock');
await ensureTopics(kafka);
const consumer = kafka.consumer({ kafkaJS: { groupId: 'payment-mock', fromBeginning: true } });
await consumer.connect();
await consumer.subscribe({ topics: ['payments.commands'] });

await consumer.run({
  eachMessage: async ({ message }) => {
    const event = JSON.parse(message.value!.toString());
    if (event.type === 'payment.requested') {
      const { order_id: orderId, amount, store_id: storeId } = event.data;
      if (skipPrefix && typeof storeId === 'string' && storeId.startsWith(skipPrefix)) {
        log('info', 'skipped (no-pay test store)', { order_id: orderId, correlation_id: event.correlation_id });
        return;
      }
      // Not awaited: each payment waits on its own, so one slow webhook never holds up the
      // rest. The cost: if this process dies inside the delay, that payment is lost and
      // checkout's timeout cancels the order, as it would for a provider that never answers.
      setTimeout(() => void sendWebhook(orderId, amount, event.correlation_id), delayMs);
    } else if (event.type === 'payment.refund_requested') {
      log('info', 'refunded', { order_id: event.data.order_id, correlation_id: event.correlation_id, amount: event.data.amount, reason: event.data.reason });
    }
  },
});
log('info', 'payment mock started', { delay_ms: delayMs, failure_rate: failureRate, skip_prefix: skipPrefix });

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, async () => {
    await consumer.disconnect();
    process.exit(0);
  });
}
