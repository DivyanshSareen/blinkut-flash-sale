// Checks the payment provider's signature:
//   X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
// The HMAC is over the exact bytes received, so the body is never parsed before this check.

import { createHmac, timingSafeEqual } from 'node:crypto';

const TOLERANCE_SECONDS = 300; // older or newer than 5 minutes: refused, so a captured request cannot be replayed later

export function verifySignature(header: unknown, raw: Buffer, secret: string, nowSeconds = Math.floor(Date.now() / 1000)): boolean {
  if (typeof header !== 'string') return false;

  // "t=123,v1=abc,v1=def": more than one v1 is allowed, so a provider can rotate secrets.
  let t: number | null = null;
  const candidates: string[] = [];
  for (const part of header.split(',')) {
    const [name, value] = part.trim().split('=', 2);
    if (name === 't' && /^\d+$/.test(value ?? '')) t = Number(value);
    if (name === 'v1' && /^[0-9a-f]{64}$/i.test(value ?? '')) candidates.push(value.toLowerCase());
  }
  if (t === null || candidates.length === 0) return false;
  if (Math.abs(nowSeconds - t) > TOLERANCE_SECONDS) return false;

  const expected = createHmac('sha256', secret).update(`${t}.`).update(raw).digest();
  // Constant-time compare, so response time does not leak how many bytes matched.
  return candidates.some((hex) => timingSafeEqual(Buffer.from(hex, 'hex'), expected));
}
