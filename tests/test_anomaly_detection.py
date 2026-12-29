"""Tests for Milestone 3: Statistical anomaly detection, zero leakage, and FPR/Recall."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.anomaly_detection.detector import DetectorConfig, compute_merchant_features


def test_anomaly_detection_precision_recall_and_fpr(pipeline_artifacts: dict[str, Any]) -> None:
    eval_report = pipeline_artifacts["metrics"]["anomaly_detection"]["evaluation"]
    ensemble = eval_report["ensemble"]

    assert ensemble["false_positive_rate"] <= 0.02, f"FPR too high: {ensemble}"
    assert ensemble["recall"] >= 0.90, f"Recall too low: {ensemble}"
    assert ensemble["precision"] >= 0.85, f"Precision too low: {ensemble}"


def test_all_three_anomaly_archetypes_detected(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        detected_types = {
            row[0]
            for row in con.execute(
                "SELECT DISTINCT anomaly_type FROM analytics.fct_anomaly_alerts"
            ).fetchall()
        }
    finally:
        con.close()

    assert "REFUND_RATE_SPIKE" in detected_types
    assert "SETTLEMENT_DELAY_DRIFT" in detected_types
    assert "DISCREPANCY_RATE_SPIKE" in detected_types


def test_causal_rolling_zscore_has_no_future_leakage() -> None:
    """Mutating future rows must never alter z-scores on earlier dates."""
    dates = pd.date_range("2026-01-01", periods=25, freq="D").strftime("%Y-%m-%d")
    base_df = pd.DataFrame(
        {
            "metric_date": dates,
            "merchant_id": ["MERCH_TEST"] * 25,
            "region": ["US"] * 25,
            "order_count": [30] * 25,
            "gross_volume_usd": [3000.0] * 25,
            "refunded_order_count": [1] * 25,
            "refund_rate": [0.03] * 25,
            "avg_settlement_lag_hours": [28.0] * 25,
            "p95_settlement_lag_hours": [36.0] * 25,
            "discrepancy_count": [0] * 25,
            "discrepancy_rate": [0.0] * 25,
            "net_unreconciled_usd": [0.0] * 25,
        }
    )

    mutated_df = base_df.copy()
    mutated_df.loc[20:, "refund_rate"] = 0.60
    mutated_df.loc[20:, "avg_settlement_lag_hours"] = 180.0

    cfg = DetectorConfig()
    feat_base = compute_merchant_features(base_df, cfg)
    feat_mut = compute_merchant_features(mutated_df, cfg)

    # All rows strictly before index 20 must have identical baselines and z-scores
    early_base = feat_base.iloc[:20][["refund_zscore", "lag_zscore", "discrepancy_zscore"]].fillna(0.0)
    early_mut = feat_mut.iloc[:20][["refund_zscore", "lag_zscore", "discrepancy_zscore"]].fillna(0.0)
    pd.testing.assert_frame_equal(early_base, early_mut)
