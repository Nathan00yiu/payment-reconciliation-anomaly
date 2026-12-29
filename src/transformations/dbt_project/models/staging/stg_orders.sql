SELECT
    CAST(order_id AS VARCHAR) AS order_id,
    CAST(merchant_id AS VARCHAR) AS merchant_id,
    CAST(customer_id AS VARCHAR) AS customer_id,
    CAST(region AS VARCHAR) AS region,
    CAST(currency AS VARCHAR) AS currency,
    CAST(gross_amount_minor AS BIGINT) AS gross_amount_minor,
    CAST(expected_fx_rate AS DOUBLE) AS expected_fx_rate,
    CAST(expected_usd_cents AS BIGINT) AS expected_usd_cents,
    CAST(expected_fee_usd_cents AS BIGINT) AS expected_fee_usd_cents,
    CAST(expected_net_usd_cents AS BIGINT) AS expected_net_usd_cents,
    CAST(order_status AS VARCHAR) AS order_status,
    CAST(created_at_utc AS TIMESTAMPTZ) AS created_at_utc,
    CAST((CAST(created_at_utc AS TIMESTAMPTZ) AT TIME ZONE 'UTC') AS DATE) AS order_date_utc
FROM {{ source('raw', 'internal_orders') }}
