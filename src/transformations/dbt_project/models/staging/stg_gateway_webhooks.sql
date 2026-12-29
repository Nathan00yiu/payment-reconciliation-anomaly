SELECT
    event_id,
    event_type,
    raw_created_at,
    event_ts_utc,
    event_date_utc,
    delivery_attempt,
    gateway,
    gateway_tx_id,
    order_id,
    merchant_id,
    region,
    currency,
    amount_minor,
    fx_rate,
    amount_usd_cents,
    fee_usd_cents,
    refund_seq,
    reason
FROM {{ ref('stg_gateway_webhooks_raw') }}
WHERE dedup_status = 'CANONICAL'
