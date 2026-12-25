// One JSON line per log entry, like the Fastify services, for the workers that have no Fastify.

export function log(level: 'info' | 'warn' | 'error', msg: string, extra: object = {}): void {
  const line = JSON.stringify({ level, time: new Date().toISOString(), msg, ...extra });
  if (level === 'info') console.log(line);
  else console.error(line);
}

export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
