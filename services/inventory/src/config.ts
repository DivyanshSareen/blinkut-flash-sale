// Reads settings from environment variables once, and stops at startup if one is missing.

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl: required('DATABASE_URL'),
  jwtSecret: required('JWT_SECRET'),
  serviceToken: required('SERVICE_TOKEN'),
  evalMode: process.env.EVAL_MODE === 'true',
  dbPoolSize: Number(process.env.DB_POOL_SIZE ?? 20),
  redisUrl: required('REDIS_URL'),
  // Spike protection (DESIGN.md): starting values, to be tuned from load tests.
  rateLimitPerSec: Number(process.env.RATE_LIMIT_PER_SEC ?? 10),
  waitingRoomBurst: Number(process.env.WAITING_ROOM_BURST ?? 1000),
  waitingRoomRate: Number(process.env.WAITING_ROOM_RATE ?? 200),
};
