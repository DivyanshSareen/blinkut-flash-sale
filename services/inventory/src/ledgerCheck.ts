// The stock check behind the oversell gauge. Postgres already refuses a stock row whose
// numbers don't add up (CHECK available + reserved + sold = seeded), so this compares the
// row with a second record: the reservations themselves.
//   oversell_units    units promised beyond the seeded stock: open holds (counted from the
//                     reservation rows) plus sold, minus seeded, summed over products. Must be 0.
//   mismatch_products products whose reserved counter differs from their open holds, e.g. a
//                     hold returned twice. Must be 0.
// One statement, so both numbers come from the same snapshot. Open holds use the partial
// index on HELD and PAYING, so it stays cheap as old reservations pile up.
// Kept in its own file with no imports, so the tests can run the exact same SQL.

export const LEDGER_CHECK_SQL = `
WITH open_holds AS (
  SELECT store_id, product_id, sum(qty)::int AS held
    FROM inventory.reservations
   WHERE status IN ('HELD', 'PAYING')
   GROUP BY store_id, product_id
)
SELECT
  coalesce(sum(greatest(coalesce(h.held, 0) + s.sold - s.seeded, 0)), 0)::int AS oversell_units,
  count(*) FILTER (WHERE s.reserved <> coalesce(h.held, 0))::int AS mismatch_products
FROM inventory.stock s
LEFT JOIN open_holds h ON h.store_id = s.store_id AND h.product_id = s.product_id`;
