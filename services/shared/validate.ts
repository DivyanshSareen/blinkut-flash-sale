// Small input checks, written by hand so "2" (a string) and 1.5 are never accepted as numbers.

import { randomUUID } from 'node:crypto';
import type { FastifyRequest } from 'fastify';

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isId(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 100;
}

export function isUuid(value: unknown): value is string {
  return typeof value === 'string' && UUID.test(value);
}

export function isIntInRange(value: unknown, min: number, max: number): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max;
}

export function asObject(body: unknown): Record<string, unknown> | null {
  return typeof body === 'object' && body !== null && !Array.isArray(body) ? (body as Record<string, unknown>) : null;
}

// Use the caller's X-Correlation-Id if it is sane, otherwise start a new one.
export function correlationId(req: FastifyRequest): string {
  const given = req.headers['x-correlation-id'];
  return typeof given === 'string' && given.length > 0 && given.length <= 100 ? given : randomUUID();
}
