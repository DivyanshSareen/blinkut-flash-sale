// Calls to inventory's /internal routes over the private Docker network.
// Returns null when inventory could not answer (down, too slow, or a 5xx): the caller
// treats that as "try again later", never as a decision.

import { config } from './config.ts';

type Answer = { status: number; body: any };

async function call(path: string, body: object, timeoutMs: number, correlationId: string | null): Promise<Answer | null> {
  try {
    const res = await fetch(config.inventoryUrl + path, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-service-token': config.serviceToken,
        ...(correlationId ? { 'x-correlation-id': correlationId } : {}),
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (res.status >= 500) return null;
    return { status: res.status, body: await res.json().catch(() => null) };
  } catch {
    return null; // connection refused, DNS failure or timeout
  }
}

// Saga step 2: 500 ms, as DESIGN.md says, so a slow inventory turns into a quick 503.
export function startPayment(reservationId: string, orderId: string, userId: string, correlationId: string) {
  return call(`/internal/reservations/${reservationId}/start-payment`, { order_id: orderId, user_id: userId }, 500, correlationId);
}

export function confirmReservation(reservationId: string, orderId: string, correlationId: string | null) {
  return call(`/internal/reservations/${reservationId}/confirm`, { order_id: orderId }, 1000, correlationId);
}

export function releaseReservation(reservationId: string, orderId: string, correlationId: string | null) {
  return call(`/internal/reservations/${reservationId}/release`, { order_id: orderId }, 1000, correlationId);
}
