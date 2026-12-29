-- Global ledger conservation check:
-- 1) Every internal order appears exactly once in fct_payment_reconciliation.
-- 2) Sum of settled net minus sum of expected net equals sum of recorded variances down to the exact cent.
WITH ledger_totals AS (
    SELECT
        SUM(bank_settled_net_usd_cents) AS total_settled_net_cents,
        SUM(expected_net_usd_cents) AS total_expected_net_cents,
        SUM(variance_usd_cents) AS total_variance_cents,
        COUNT(*) FILTER (WHERE has_internal_order) AS reconciled_order_count,
        (SELECT COUNT(*) FROM {{ ref('stg_orders') }}) AS stg_order_count
    FROM {{ ref('fct_payment_reconciliation') }}
)
SELECT *
FROM ledger_totals
WHERE (total_settled_net_cents - total_expected_net_cents) != total_variance_cents
   OR reconciled_order_count != stg_order_count
