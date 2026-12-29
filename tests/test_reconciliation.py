"""Tests for Milestone 2: Deterministic DuckDB + dbt reconciliation and data quality."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb


def test_dbt_build_and_all_dq_tests_pass(pipeline_artifacts: dict[str, Any]) -> None:
    recon = pipeline_artifacts["metrics"]["reconciliation"]
    assert recon["dbt_passed"] is True
    assert recon["sql_resolution_rate_pct"] >= 99.0


def test_webhook_deduplication_exact_and_logical(pipeline_artifacts: dict[str, Any]) -> None:
    raw_dir: Path = pipeline_artifacts["raw_dir"]
    db_path: Path = pipeline_artifacts["db_path"]
    manifest = json.loads((raw_dir / "ground_truth_manifest.json").read_text(encoding="utf-8"))

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        dups = dict(
            con.execute(
                "SELECT dedup_status, COUNT(*) FROM analytics.stg_webhook_duplicates GROUP BY dedup_status"
            ).fetchall()
        )
        # Verify zero surviving duplicate event_ids in canonical staging table
        surviving_dups = con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT event_id FROM analytics.stg_gateway_webhooks GROUP BY event_id HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
    finally:
        con.close()

    assert surviving_dups == 0
    assert dups["EXACT_EVENT_ID_DUPLICATE"] == manifest["injected_bug_counts"]["exact_duplicate_webhooks"]
    assert dups["LOGICAL_RETRY_DUPLICATE"] == manifest["injected_bug_counts"]["logical_duplicate_webhooks"]


def test_exact_balance_and_rounding_tolerance_boundaries(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        bad_matched = con.execute(
            """
            SELECT COUNT(*) FROM analytics.fct_payment_reconciliation
            WHERE reconciliation_status = 'MATCHED' AND variance_usd_cents != 0
            """
        ).fetchone()[0]

        bad_rounding = con.execute(
            """
            SELECT COUNT(*) FROM analytics.fct_payment_reconciliation
            WHERE reconciliation_status = 'MATCHED_WITH_ROUNDING_TOLERANCE'
              AND (ABS(variance_usd_cents) > 2 OR currency = 'USD' OR fee_variance_usd_cents != 0 OR requires_llm_triage)
            """
        ).fetchone()[0]

        negative_lags = con.execute(
            """
            SELECT COUNT(*) FROM analytics.fct_payment_reconciliation
            WHERE settlement_lag_hours IS NOT NULL AND settlement_lag_hours <= 0
            """
        ).fetchone()[0]
    finally:
        con.close()

    assert bad_matched == 0, "MATCHED rows must have exact 0-cent variance"
    assert bad_rounding == 0, "Rounding tolerance must strictly isolate <=2c non-USD FX variance"
    assert negative_lags == 0, "UTC timezone normalization must yield strictly positive settlement lag"


def test_all_injected_exceptions_recovered(pipeline_artifacts: dict[str, Any]) -> None:
    raw_dir: Path = pipeline_artifacts["raw_dir"]
    manifest = json.loads((raw_dir / "ground_truth_manifest.json").read_text(encoding="utf-8"))
    bugs = manifest["injected_bug_counts"]
    breakdown = pipeline_artifacts["metrics"]["reconciliation"]["status_breakdown"]

    assert breakdown["MISSING_SETTLEMENT"]["count"] == bugs["missing_settlement_orders"]
    assert breakdown["ORPHAN_SETTLEMENT"]["count"] == bugs["orphan_settlement_rows"]
    assert breakdown["AMOUNT_MISMATCH"]["count"] == bugs["amount_mismatch_orders"]
    assert breakdown["OVER_REFUND"]["count"] == bugs["over_refund_orders"]
    assert breakdown["MISSING_GATEWAY_CAPTURE"]["count"] == bugs["missing_gateway_capture_orders"]
