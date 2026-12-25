// Shared by every service.
// 1. User tokens: HS256 JWTs, signed and checked with node:crypto (no library).
//    A token is base64url(header) . base64url(payload) . base64url(HMAC-SHA256 of the first two parts).
// 2. The service token that callers of /internal routes must send.

import { createHmac, timingSafeEqual } from 'node:crypto';
import type { FastifyRequest } from 'fastify';

const TOKEN_LIFETIME_SECONDS = 24 * 60 * 60;

// We only ever issue this header, so we only ever accept it. That rules out "alg: none".
const HEADER = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');

function signature(data: string, secret: string): Buffer {
  return createHmac('sha256', secret).update(data).digest();
}

// Constant-time compare, so response timing does not leak how much of a guess was right.
function sameBytes(a: Buffer, b: Buffer): boolean {
  return a.length === b.length && timingSafeEqual(a, b);
}

export function signToken(userId: string, secret: string): string {
  const now = Math.floor(Date.now() / 1000);
  const payload = Buffer.from(JSON.stringify({ sub: userId, iat: now, exp: now + TOKEN_LIFETIME_SECONDS })).toString('base64url');
  return `${HEADER}.${payload}.${signature(`${HEADER}.${payload}`, secret).toString('base64url')}`;
}

// Returns the user id, or null if the token is missing, forged or expired.
export function userFromRequest(req: FastifyRequest, secret: string): string | null {
  const auth = req.headers.authorization;
  if (!auth || !auth.startsWith('Bearer ')) return null;

  const parts = auth.slice('Bearer '.length).split('.');
  if (parts.length !== 3) return null;
  const [header, payload, sig] = parts;
  if (header !== HEADER) return null;
  if (!sameBytes(Buffer.from(sig, 'base64url'), signature(`${header}.${payload}`, secret))) return null;

  let claims: { sub?: unknown; exp?: unknown };
  try {
    claims = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
  if (typeof claims.sub !== 'string' || typeof claims.exp !== 'number') return null;
  if (claims.exp < Math.floor(Date.now() / 1000)) return null;
  return claims.sub;
}

// /internal routes: the caller must send X-Service-Token with the shared secret.
export function hasServiceToken(req: FastifyRequest, expected: string): boolean {
  const given = req.headers['x-service-token'];
  return typeof given === 'string' && sameBytes(Buffer.from(given), Buffer.from(expected));
}
