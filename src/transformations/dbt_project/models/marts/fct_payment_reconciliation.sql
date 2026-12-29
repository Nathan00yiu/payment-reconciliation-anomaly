WITH joined AS (
    SELECT
        COALESCE(o.order_id, g.order_id, b.order_id) AS order_id,
        COALESCE(g.gateway_tx_id, b.gateway_tx_id) AS gateway_tx_id,
        b.settlement_id,
        b.batch_id,
        b.bank_name,
        COALESCE(o.merchant_id, g.merchant_id, b.merchant_id) AS merchant_id,
        COALESCE(o.region, g.region, b.region) AS region,
        COALESCE(o.currency, g.currency, 'USD') AS currency,
        o.created_at_utc AS order_created_at_utc,
        COALESCE(o.order_date_utc, b.settlement_date_utc) AS metric_date,
        g.captured_at_utc,
        b.settled_at_utc,
        b.settlement_date_utc,
        b.settlement_date_local,
        (o.order_id IS NOT NULL) AS has_internal_order,
        (COALESCE(g.capture_count, 0) > 0) AS has_gateway_capture,
        (b.order_id IS NOT NULL) AS has_bank_settlement,
        COALESCE(o.expected_usd_cents, 0) AS order_gross_usd_cents,
        COALESCE(o.expected_fee_usd_cents, 0) AS order_expected_fee_usd_cents,
        COALESCE(g.captured_usd_cents, 0) AS gateway_captured_usd_cents,
        COALESCE(g.gateway_fee_usd_cents, 0) AS gateway_fee_usd_cents,
        COALESCE(g.refund_event_count, 0) AS refund_event_count,
        COALESCE(g.refunded_usd_cents, 0) AS gateway_refunded_usd_cents,
        COALESCE(g.is_partial_refund_split, FALSE) AS is_partial_refund_split,
        COALESCE(g.is_over_refund, FALSE) AS is_over_refund,
        COALESCE(b.settled_gross_usd_cents, 0) AS bank_settled_gross_usd_cents,
        COALESCE(b.settled_fee_usd_cents, 0) AS bank_settled_fee_usd_cents,
        COALESCE(b.settled_refund_usd_cents, 0) AS bank_settled_refund_usd_cents,
        COALESCE(b.settled_net_usd_cents, 0) AS bank_settled_net_usd_cents,
        CASE
            WHEN o.order_id IS NOT NULL THEN
                o.expected_usd_cents - o.expected_fee_usd_cents - COALESCE(g.refunded_usd_cents, 0)
            ELSE 0
        END AS expected_net_usd_cents,
        CASE
            WHEN g.captured_at_utc IS NOT NULL AND b.settled_at_utc IS NOT NULL THEN
                ROUND(epoch(b.settled_at_utc - g.captured_at_utc) / 3600.0, 2)
            ELSE NULL
        END AS settlement_lag_hours
    FROM {{ ref('stg_orders') }} AS o
    FULL OUTER JOIN {{ ref('int_gateway_order_ledger') }} AS g
        ON o.order_id = g.order_id
    FULL OUTER JOIN {{ ref('int_bank_order_ledger') }} AS b
        ON COALESCE(o.order_id, g.order_id) = b.order_id
),

classified AS (
    SELECT
        *,
        (bank_settled_net_usd_cents - expected_net_usd_cents) AS variance_usd_cents,
        (bank_settled_fee_usd_cents - order_expected_fee_usd_cents) AS fee_variance_usd_cents,
        CASE
            WHEN NOT has_internal_order AND has_bank_settlement THEN 'ORPHAN_SETTLEMENT'
            WHEN has_internal_order AND NOT has_gateway_capture THEN 'MISSING_GATEWAY_CAPTURE'
            WHEN is_over_refund THEN 'OVER_REFUND'
            WHEN NOT has_bank_settlement THEN 'MISSING_SETTLEMENT'
            WHEN (bank_settled_net_usd_cents - expected_net_usd_cents) = 0 THEN 'MATCHED'
            WHEN ABS(bank_settled_net_usd_cents - expected_net_usd_cents) <= 2
                 AND currency != 'USD'
                 AND bank_settled_fee_usd_cents = order_expected_fee_usd_cents
                THEN 'MATCHED_WITH_ROUNDING_TOLERANCE'
            ELSE 'AMOUNT_MISMATCH'
        END AS reconciliation_status
    FROM joined
)

SELECT
    *,
    (reconciliation_status NOT IN ('MATCHED', 'MATCHED_WITH_ROUNDING_TOLERANCE')) AS requires_llm_triage
FROM classified
