-- Exact amount balance check: every MATCHED order must have 0-cent variance.
SELECT
    order_id,
    expected_net_usd_cents,
    bank_settled_net_usd_cents,
    variance_usd_cents
FROM {{ ref('fct_payment_reconciliation') }}
WHERE reconciliation_status = 'MATCHED'
  AND (
      variance_usd_cents != 0
      OR bank_settled_net_usd_cents != expected_net_usd_cents
  )
