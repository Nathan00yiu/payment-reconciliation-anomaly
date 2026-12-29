-- Conservation of webhook rows across deduplication: zero silent drops, zero surviving duplicates.
WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('raw', 'gateway_webhooks') }}) AS raw_count,
        (SELECT COUNT(*) FROM {{ ref('stg_gateway_webhooks') }}) AS canonical_count,
        (SELECT COUNT(*) FROM {{ ref('stg_webhook_duplicates') }}) AS duplicate_count
)
SELECT
    raw_count,
    canonical_count,
    duplicate_count
FROM counts
WHERE raw_count != canonical_count + duplicate_count
