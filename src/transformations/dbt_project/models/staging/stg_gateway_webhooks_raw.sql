WITH parsed AS (
    SELECT
        CAST(event_id AS VARCHAR) AS event_id,
        CAST(event_type AS VARCHAR) AS event_type,
        CAST(created_at AS VARCHAR) AS raw_created_at,
        CAST(created_at AS TIMESTAMPTZ) AS event_ts_utc,
        CAST((CAST(created_at AS TIMESTAMPTZ) AT TIME ZONE 'UTC') AS DATE) AS event_date_utc,
        CAST(delivery_attempt AS INTEGER) AS delivery_attempt,
        CAST(gateway AS VARCHAR) AS gateway,
        CAST(payload.gateway_tx_id AS VARCHAR) AS gateway_tx_id,
        CAST(payload.order_id AS VARCHAR) AS order_id,
        CAST(payload.merchant_id AS VARCHAR) AS merchant_id,
        CAST(payload.region AS VARCHAR) AS region,
        CAST(payload.currency AS VARCHAR) AS currency,
        CAST(payload.amount_minor AS BIGINT) AS amount_minor,
        CAST(payload.fx_rate AS DOUBLE) AS fx_rate,
        CAST(payload.amount_usd_cents AS BIGINT) AS amount_usd_cents,
        CAST(payload.fee_usd_cents AS BIGINT) AS fee_usd_cents,
        CAST(payload.refund_seq AS INTEGER) AS refund_seq,
        CAST(payload.reason AS VARCHAR) AS reason
    FROM {{ source('raw', 'gateway_webhooks') }}
),

exact_ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY delivery_attempt ASC, event_ts_utc ASC
        ) AS exact_event_rn
    FROM parsed
),

exact_unique AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id, event_type, amount_minor, refund_seq
            ORDER BY event_ts_utc ASC, event_id ASC
        ) AS logical_event_rn
    FROM exact_ranked
    WHERE exact_event_rn = 1
),

exact_dups AS (
    SELECT
        *,
        CAST(NULL AS BIGINT) AS logical_event_rn
    FROM exact_ranked
    WHERE exact_event_rn > 1
)

SELECT
    *,
    CASE
        WHEN exact_event_rn > 1 THEN 'EXACT_EVENT_ID_DUPLICATE'
        WHEN logical_event_rn > 1 THEN 'LOGICAL_RETRY_DUPLICATE'
        ELSE 'CANONICAL'
    END AS dedup_status
FROM (
    SELECT * FROM exact_unique
    UNION ALL
    SELECT * FROM exact_dups
)
