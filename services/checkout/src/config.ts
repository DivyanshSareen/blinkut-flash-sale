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
  webhookSecret: required('WEBHOOK_SECRET'),
  inventoryUrl: required('INVENTORY_URL'),
  dbPoolSize: Number(process.env.DB_POOL_SIZE ?? 20),
};
