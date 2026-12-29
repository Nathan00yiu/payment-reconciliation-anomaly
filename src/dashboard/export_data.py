"""Extract structured DuckDB reconciliation, anomaly, and ticket datasets for the FinOps dashboard."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def export_dashboard_payload(
    processed_dir: Path | None = None,
    raw_dir: Path | None = None,
) -> dict[str, Any]:
    """Read DuckDB marts and processed artifacts into a single JSON-serializable payload."""
    proc = Path(processed_dir or PROJECT_ROOT / "data" / "processed")
    raw = Path(raw_dir or PROJECT_ROOT / "data" / "raw")
    db_path = proc / "payments.duckdb"

    metrics = json.loads((proc / "pipeline_metrics.json").read_text(encoding="utf-8"))
    anomalies_payload = json.loads((proc / "anomalies.json").read_text(encoding="utf-8"))
    tickets = json.loads((proc / "triage_tickets.json").read_text(encoding="utf-8"))

    # Load supporting logs if present
    logs_path = raw / "supporting_logs.jsonl"
    supporting_logs: list[dict[str, Any]] = []
    if logs_path.exists():
        with logs_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    supporting_logs.append(json.loads(line))

    # Collect every transaction ID cited across all tickets so every citation chip is clickable
    cited_ids: set[str] = set()
    for t in tickets:
        for oid in t.get("cited_transaction_ids", []):
            cited_ids.add(str(oid))

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        # 1. Daily totals across all merchants (for Overview volume & exception trend chart)
        daily_totals_cur = con.execute(
            """
            SELECT
                CAST(metric_date AS VARCHAR) AS metric_date,
                SUM(order_count) AS order_count,
                ROUND(SUM(gross_volume_usd), 2) AS gross_volume_usd,
                SUM(refunded_order_count) AS refunded_order_count,
                SUM(discrepancy_count) AS discrepancy_count,
                SUM(rounding_tolerance_count) AS rounding_tolerance_count,
                ROUND(AVG(avg_settlement_lag_hours), 2) AS avg_lag_hours,
                ROUND(SUM(net_unreconciled_usd), 2) AS net_unreconciled_usd
            FROM analytics.mart_daily_merchant_metrics
            GROUP BY metric_date
            ORDER BY metric_date
            """
        )
        dt_cols = [d[0] for d in daily_totals_cur.description]
        daily_totals = [dict(zip(dt_cols, r)) for r in daily_totals_cur.fetchall()]

        # 2. Merchant-day time series with causal baselines & z-scores (for Anomaly Monitor)
        ms_cur = con.execute(
            """
            SELECT
                CAST(metric_date AS VARCHAR) AS metric_date,
                merchant_id,
                region,
                order_count,
                ROUND(gross_volume_usd, 2) AS gross_volume_usd,
                refunded_order_count,
                ROUND(refund_rate, 4) AS refund_rate,
                ROUND(COALESCE(refund_baseline, 0.0), 4) AS refund_baseline,
                ROUND(COALESCE(refund_zscore, 0.0), 2) AS refund_zscore,
                ROUND(COALESCE(avg_settlement_lag_hours, 0.0), 2) AS avg_settlement_lag_hours,
                ROUND(COALESCE(lag_baseline, 0.0), 2) AS lag_baseline,
                ROUND(COALESCE(lag_zscore, 0.0), 2) AS lag_zscore,
                discrepancy_count,
                ROUND(discrepancy_rate, 4) AS discrepancy_rate,
                ROUND(COALESCE(discrepancy_zscore, 0.0), 2) AS discrepancy_zscore,
                ROUND(COALESCE(iforest_score, 0.0), 4) AS iforest_score,
                CAST(COALESCE(iforest_flag, FALSE) AS BOOLEAN) AS iforest_flag,
                ROUND(net_unreconciled_usd, 2) AS net_unreconciled_usd
            FROM analytics.mart_merchant_anomaly_scores
            ORDER BY merchant_id, metric_date
            """
        )
        ms_cols = [d[0] for d in ms_cur.description]
        merchant_series = [dict(zip(ms_cols, r)) for r in ms_cur.fetchall()]

        # 3. Merchant summary table
        merch_cur = con.execute(
            """
            SELECT
                merchant_id,
                region,
                MIN(currency) AS currency,
                COUNT(*) FILTER (WHERE has_internal_order) AS total_orders,
                ROUND(SUM(order_gross_usd_cents) FILTER (WHERE has_internal_order) / 100.0, 2) AS gross_volume_usd,
                COUNT(*) FILTER (WHERE requires_llm_triage) AS flagged_count,
                COUNT(*) FILTER (WHERE reconciliation_status = 'MATCHED_WITH_ROUNDING_TOLERANCE') AS rounding_count,
                ROUND(AVG(settlement_lag_hours) FILTER (WHERE settlement_lag_hours IS NOT NULL), 1) AS avg_lag_hours,
                ROUND(COALESCE(SUM(ABS(variance_usd_cents)) FILTER (WHERE requires_llm_triage), 0) / 100.0, 2) AS flagged_usd
            FROM analytics.fct_payment_reconciliation
            GROUP BY merchant_id, region
            ORDER BY merchant_id
            """
        )
        m_cols = [d[0] for d in merch_cur.description]
        merchants = [dict(zip(m_cols, r)) for r in merch_cur.fetchall()]

        # 4. Ledger rows: ALL flagged exceptions + cited ticket transactions + 40 sample matched/rounding rows
        tx_cur = con.execute(
            """
            WITH flagged_and_cited AS (
                SELECT * FROM analytics.fct_payment_reconciliation
                WHERE requires_llm_triage = TRUE
            ),
            sample_resolved AS (
                SELECT * FROM analytics.fct_payment_reconciliation
                WHERE requires_llm_triage = FALSE
                ORDER BY order_id DESC
                LIMIT 40
            ),
            combined AS (
                SELECT * FROM flagged_and_cited
                UNION
                SELECT * FROM sample_resolved
            )
            SELECT
                order_id,
                gateway_tx_id,
                settlement_id,
                batch_id,
                bank_name,
                merchant_id,
                region,
                currency,
                CAST(metric_date AS VARCHAR) AS metric_date,
                CAST(order_created_at_utc AS VARCHAR) AS order_created_at_utc,
                CAST(captured_at_utc AS VARCHAR) AS captured_at_utc,
                CAST(settled_at_utc AS VARCHAR) AS settled_at_utc,
                CAST(settlement_date_local AS VARCHAR) AS settlement_date_local,
                CAST(settlement_date_utc AS VARCHAR) AS settlement_date_utc,
                reconciliation_status,
                requires_llm_triage,
                order_gross_usd_cents,
                order_expected_fee_usd_cents,
                gateway_captured_usd_cents,
                refund_event_count,
                gateway_refunded_usd_cents,
                is_partial_refund_split,
                bank_settled_gross_usd_cents,
                bank_settled_fee_usd_cents,
                bank_settled_refund_usd_cents,
                bank_settled_net_usd_cents,
                expected_net_usd_cents,
                variance_usd_cents,
                fee_variance_usd_cents,
                settlement_lag_hours
            FROM combined
            ORDER BY requires_llm_triage DESC, ABS(variance_usd_cents) DESC, order_id ASC
            """
        )
        tx_cols = [d[0] for d in tx_cur.description]
        ledger_rows = [dict(zip(tx_cols, r)) for r in tx_cur.fetchall()]

        # Ensure any ticket-cited order ID not already in ledger_rows is also available for timeline lookup
        existing_ids = {row["order_id"] for row in ledger_rows}
        extra_ids = sorted(cited_ids - existing_ids)
        extra_txs: dict[str, dict[str, Any]] = {}
        if extra_ids:
            placeholders = ", ".join(["?"] * len(extra_ids))
            ex_cur = con.execute(
                f"""
                SELECT
                    order_id, gateway_tx_id, settlement_id, batch_id, bank_name,
                    merchant_id, region, currency, CAST(metric_date AS VARCHAR) AS metric_date,
                    CAST(order_created_at_utc AS VARCHAR) AS order_created_at_utc,
                    CAST(captured_at_utc AS VARCHAR) AS captured_at_utc,
                    CAST(settled_at_utc AS VARCHAR) AS settled_at_utc,
                    CAST(settlement_date_local AS VARCHAR) AS settlement_date_local,
                    CAST(settlement_date_utc AS VARCHAR) AS settlement_date_utc,
                    reconciliation_status, requires_llm_triage,
                    order_gross_usd_cents, order_expected_fee_usd_cents,
                    gateway_captured_usd_cents, refund_event_count,
                    gateway_refunded_usd_cents, is_partial_refund_split,
                    bank_settled_gross_usd_cents, bank_settled_fee_usd_cents,
                    bank_settled_refund_usd_cents, bank_settled_net_usd_cents,
                    expected_net_usd_cents, variance_usd_cents,
                    fee_variance_usd_cents, settlement_lag_hours
                FROM analytics.fct_payment_reconciliation
                WHERE order_id IN ({placeholders})
                """,
                extra_ids,
            )
            ex_cols = [d[0] for d in ex_cur.description]
            for r in ex_cur.fetchall():
                rec = dict(zip(ex_cols, r))
                extra_txs[rec["order_id"]] = rec

        # 5. Pre-fetch raw+deduped webhook audit history for all ledger + cited orders
        timeline_ids = sorted(existing_ids | cited_ids)
        webhooks_by_order: dict[str, list[dict[str, Any]]] = {}
        if timeline_ids:
            placeholders = ", ".join(["?"] * len(timeline_ids))
            wh_cur = con.execute(
                f"""
                SELECT
                    order_id, event_id, event_type, raw_created_at,
                    CAST(event_ts_utc AS VARCHAR) AS event_ts_utc,
                    delivery_attempt, amount_usd_cents, fee_usd_cents,
                    refund_seq, reason, dedup_status
                FROM analytics.stg_gateway_webhooks_raw
                WHERE order_id IN ({placeholders})
                ORDER BY order_id, event_ts_utc ASC
                """,
                timeline_ids,
            )
            wh_cols = [d[0] for d in wh_cur.description]
            for r in wh_cur.fetchall():
                rec = dict(zip(wh_cols, r))
                webhooks_by_order.setdefault(rec["order_id"], []).append(rec)

        # 6. Exact duplicate breakdown for static SQL workbench parity
        dup_cur = con.execute(
            """
            SELECT dedup_status, event_type, COUNT(*) AS suppressed_count
            FROM analytics.stg_webhook_duplicates
            GROUP BY dedup_status, event_type
            ORDER BY suppressed_count DESC
            """
        )
        dup_cols = [d[0] for d in dup_cur.description]
        suppressed_duplicates = [dict(zip(dup_cols, r)) for r in dup_cur.fetchall()]
    finally:
        con.close()

    dbt_quality_checks = [
        {
            "name": "assert_exact_matched_balance",
            "category": "Exact Balance",
            "rule": "Every MATCHED order has variance_usd_cents = 0 and bank_settled_net = expected_net.",
            "status": "PASS" if metrics["reconciliation"]["dbt_passed"] else "FAIL",
        },
        {
            "name": "assert_rounding_within_tolerance",
            "category": "FX Guardrail",
            "rule": "MATCHED_WITH_ROUNDING_TOLERANCE strictly limited to <=2c on non-USD orders with 0 fee variance.",
            "status": "PASS" if metrics["reconciliation"]["dbt_passed"] else "FAIL",
        },
        {
            "name": "assert_webhook_dedup_integrity",
            "category": "Conservation",
            "rule": "COUNT(raw_webhooks) = COUNT(canonical_webhooks) + COUNT(suppressed_duplicates); zero silent drops.",
            "status": "PASS" if metrics["reconciliation"]["dbt_passed"] else "FAIL",
        },
        {
            "name": "assert_global_ledger_conservation",
            "category": "Accounting Invariant",
            "rule": "SUM(settled_net) - SUM(expected_net) = SUM(variance) across entire ledger to the exact cent.",
            "status": "PASS" if metrics["reconciliation"]["dbt_passed"] else "FAIL",
        },
        {
            "name": "schema_uniqueness_not_null_referential",
            "category": "Schema Integrity",
            "rule": "Primary key uniqueness, not-null, accepted currency/region/status values, and FK integrity.",
            "status": "PASS" if metrics["reconciliation"]["dbt_passed"] else "FAIL",
        },
    ]

    return {
        "metrics": metrics,
        "daily_totals": daily_totals,
        "merchants": merchants,
        "merchant_series": merchant_series,
        "ledger_rows": ledger_rows,
        "extra_transactions": extra_txs,
        "webhooks_by_order": webhooks_by_order,
        "suppressed_duplicates": suppressed_duplicates,
        "anomaly_alerts": anomalies_payload.get("alerts", []),
        "tickets": tickets,
        "supporting_logs": supporting_logs,
        "dbt_quality_checks": dbt_quality_checks,
    }
