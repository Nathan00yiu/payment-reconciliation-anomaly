SELECT
    order_id,
    MIN(gateway_tx_id) AS gateway_tx_id,
    MIN(merchant_id) AS merchant_id,
    MIN(region) AS region,
    MIN(currency) AS currency,
    COUNT(*) FILTER (WHERE event_type = 'payment.captured') AS capture_count,
    COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'payment.captured'), 0) AS captured_usd_cents,
    COALESCE(SUM(fee_usd_cents) FILTER (WHERE event_type = 'payment.captured'), 0) AS gateway_fee_usd_cents,
    MIN(event_ts_utc) FILTER (WHERE event_type = 'payment.captured') AS captured_at_utc,
    COUNT(*) FILTER (WHERE event_type = 'refund.succeeded') AS refund_event_count,
    COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'refund.succeeded'), 0) AS refunded_usd_cents,
    MIN(event_ts_utc) FILTER (WHERE event_type = 'refund.succeeded') AS first_refund_at_utc,
    COUNT(*) FILTER (WHERE event_type = 'refund.succeeded') > 1 AS is_partial_refund_split,
    COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'refund.succeeded'), 0)
        > COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'payment.captured'), 0)
        AS is_over_refund,
    (
        COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'payment.captured'), 0)
        - COALESCE(SUM(fee_usd_cents) FILTER (WHERE event_type = 'payment.captured'), 0)
        - COALESCE(SUM(amount_usd_cents) FILTER (WHERE event_type = 'refund.succeeded'), 0)
    ) AS gateway_expected_net_usd_cents
FROM {{ ref('stg_gateway_webhooks') }}
GROUP BY order_id
