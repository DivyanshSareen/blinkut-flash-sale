// Inventory's own gauges, read from Postgres when Prometheus scrapes (every 5 s).
// With two replicas both report the same numbers; the dashboard takes the max.

import { dbGauge } from '../../shared/observability.ts';
import { pool } from './db.ts';
import { LEDGER_CHECK_SQL } from './ledgerCheck.ts';

async function ledgerCheck(): Promise<{ oversell_units: number; mismatch_products: number }> {
  return (await pool.query(LEDGER_CHECK_SQL)).rows[0];
}

export function registerGauges(): void {
  dbGauge('blinkut_oversell_units', 'Units promised beyond seeded stock (open holds + sold - seeded). Must be 0.',
    async () => (await ledgerCheck()).oversell_units);
  dbGauge('blinkut_ledger_mismatch_products', 'Products whose reserved counter differs from their open holds. Must be 0.',
    async () => (await ledgerCheck()).mismatch_products);
  dbGauge('blinkut_outbox_unsent', 'Outbox rows not yet accepted by Redpanda',
    async () => (await pool.query('SELECT count(*)::int AS n FROM outbox WHERE sent_at IS NULL')).rows[0].n,
    { schema: 'inventory' });
}
