-- Currency rounding guardrail: rounding tolerance applies strictly to <= 2 USD cents on non-USD orders with zero fee variance.
SELECT
    order_id,
    currency,
    variance_usd_cents,
    fee_variance_usd_cents
FROM {{ ref('fct_payment_reconciliation') }}
WHERE reconciliation_status = 'MATCHED_WITH_ROUNDING_TOLERANCE'
  AND (
      ABS(variance_usd_cents) > 2
      OR currency = 'USD'
      OR fee_variance_usd_cents != 0
  )
