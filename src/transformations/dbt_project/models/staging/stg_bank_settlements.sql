WITH typed AS (
    SELECT
        CAST(settlement_id AS VARCHAR) AS settlement_id,
        CAST(batch_id AS VARCHAR) AS batch_id,
        CAST(bank_name AS VARCHAR) AS bank_name,
        CAST(bank_timezone AS VARCHAR) AS bank_timezone,
        CAST(order_id AS VARCHAR) AS order_id,
        CAST(gateway_tx_id AS VARCHAR) AS gateway_tx_id,
        CAST(merchant_id AS VARCHAR) AS merchant_id,
        CAST(region AS VARCHAR) AS region,
        CAST(settlement_currency AS VARCHAR) AS settlement_currency,
        CAST(settled_gross_usd_cents AS BIGINT) AS settled_gross_usd_cents,
        CAST(settled_fee_usd_cents AS BIGINT) AS settled_fee_usd_cents,
        CAST(settled_refund_usd_cents AS BIGINT) AS settled_refund_usd_cents,
        CAST(settled_net_usd_cents AS BIGINT) AS settled_net_usd_cents,
        CAST(bank_fx_rate AS DOUBLE) AS bank_fx_rate,
        CAST(settled_at_local AS TIMESTAMP) AS settled_at_local,
        CAST(settlement_date_local AS DATE) AS settlement_date_local
    FROM {{ source('raw', 'bank_settlements') }}
)

SELECT
    *,
    timezone(bank_timezone, settled_at_local) AS settled_at_utc,
    CAST((timezone(bank_timezone, settled_at_local) AT TIME ZONE 'UTC') AS DATE) AS settlement_date_utc
FROM typed
