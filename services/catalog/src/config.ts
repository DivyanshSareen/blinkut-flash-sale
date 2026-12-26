// Reads settings from environment variables once, and stops at startup if one is missing.

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`missing environment variable ${name}`);
  return value;
}

export const config = {
  port: Number(process.env.PORT ?? 3000),
  redisUrl: required('REDIS_URL'),
  kafkaBrokers: required('KAFKA_BROKERS'),
};
