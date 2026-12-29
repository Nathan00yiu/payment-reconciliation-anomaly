SELECT
    order_id,
    MIN(settlement_id) AS settlement_id,
    MIN(batch_id) AS batch_id,
    MIN(bank_name) AS bank_name,
    MIN(bank_timezone) AS bank_timezone,
    MIN(gateway_tx_id) AS gateway_tx_id,
    MIN(merchant_id) AS merchant_id,
    MIN(region) AS region,
    COUNT(*) AS settlement_row_count,
    SUM(settled_gross_usd_cents) AS settled_gross_usd_cents,
    SUM(settled_fee_usd_cents) AS settled_fee_usd_cents,
    SUM(settled_refund_usd_cents) AS settled_refund_usd_cents,
    SUM(settled_net_usd_cents) AS settled_net_usd_cents,
    MIN(settled_at_utc) AS settled_at_utc,
    MIN(settlement_date_utc) AS settlement_date_utc,
    MIN(settlement_date_local) AS settlement_date_local
FROM {{ ref('stg_bank_settlements') }}
GROUP BY order_id
