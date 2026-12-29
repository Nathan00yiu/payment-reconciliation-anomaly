SELECT
    event_id,
    event_type,
    order_id,
    gateway_tx_id,
    merchant_id,
    delivery_attempt,
    event_ts_utc,
    dedup_status
FROM {{ ref('stg_gateway_webhooks_raw') }}
WHERE dedup_status != 'CANONICAL'
