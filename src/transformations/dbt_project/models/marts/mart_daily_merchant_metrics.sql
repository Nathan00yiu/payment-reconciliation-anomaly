SELECT
    metric_date,
    merchant_id,
    region,
    COUNT(*) FILTER (WHERE has_internal_order) AS order_count,
    ROUND(SUM(order_gross_usd_cents) FILTER (WHERE has_internal_order) / 100.0, 2) AS gross_volume_usd,
    COUNT(*) FILTER (WHERE has_internal_order AND refund_event_count > 0) AS refunded_order_count,
    ROUND(
        CAST(COUNT(*) FILTER (WHERE has_internal_order AND refund_event_count > 0) AS DOUBLE)
        / NULLIF(COUNT(*) FILTER (WHERE has_internal_order), 0),
        6
    ) AS refund_rate,
    ROUND(AVG(settlement_lag_hours) FILTER (WHERE settlement_lag_hours IS NOT NULL), 2) AS avg_settlement_lag_hours,
    ROUND(
        QUANTILE_CONT(settlement_lag_hours, 0.95) FILTER (WHERE settlement_lag_hours IS NOT NULL),
        2
    ) AS p95_settlement_lag_hours,
    COUNT(*) FILTER (WHERE requires_llm_triage) AS discrepancy_count,
    ROUND(
        CAST(COUNT(*) FILTER (WHERE requires_llm_triage) AS DOUBLE)
        / NULLIF(COUNT(*) FILTER (WHERE has_internal_order), 0),
        6
    ) AS discrepancy_rate,
    COUNT(*) FILTER (WHERE reconciliation_status = 'MATCHED_WITH_ROUNDING_TOLERANCE') AS rounding_tolerance_count,
    COUNT(*) FILTER (WHERE reconciliation_status = 'ORPHAN_SETTLEMENT') AS orphan_settlement_count,
    ROUND(
        COALESCE(SUM(ABS(variance_usd_cents)) FILTER (WHERE requires_llm_triage), 0) / 100.0,
        2
    ) AS net_unreconciled_usd
FROM {{ ref('fct_payment_reconciliation') }}
GROUP BY metric_date, merchant_id, region
ORDER BY metric_date, merchant_id
