"""Evaluation harness measuring Precision, Recall, F1, and False-Positive Rate (FPR)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _score_binary_sets(
    predicted: set[tuple[str, str]],
    truth: set[tuple[str, str]],
    universe: set[tuple[str, str]],
) -> dict[str, Any]:
    tp = len(predicted & truth)
    fp = len(predicted - truth)
    fn = len(truth - predicted)
    tn = len((universe - truth) - predicted)

    precision = tp / (tp + fp) if (tp + fp) > 0 else 1.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 1.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0

    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "false_positive_rate": round(fpr, 4),
        "false_positive_keys": sorted([f"{d}:{m}" for d, m in (predicted - truth)]),
        "false_negative_keys": sorted([f"{d}:{m}" for d, m in (truth - predicted)]),
    }


def evaluate_anomaly_detection(
    db_path: Path | None = None,
    manifest_path: Path | None = None,
) -> dict[str, Any]:
    """Compare detected merchant-day anomalies against ground_truth_manifest.json."""
    duckdb_path = Path(db_path or PROJECT_ROOT / "data" / "processed" / "payments.duckdb")
    gt_path = Path(manifest_path or PROJECT_ROOT / "data" / "raw" / "ground_truth_manifest.json")

    manifest = json.loads(gt_path.read_text(encoding="utf-8"))
    truth_keys: set[tuple[str, str]] = {
        (a["metric_date"], a["merchant_id"]) for a in manifest["ground_truth_anomalies"]
    }

    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        universe_rows = con.execute(
            "SELECT CAST(metric_date AS VARCHAR), merchant_id FROM analytics.mart_merchant_anomaly_scores"
        ).fetchall()
        universe_keys = {(str(d), str(m)) for d, m in universe_rows}

        ensemble_rows = con.execute(
            "SELECT CAST(metric_date AS VARCHAR), merchant_id FROM analytics.fct_anomaly_alerts"
        ).fetchall()
        ensemble_keys = {(str(d), str(m)) for d, m in ensemble_rows}

        zscore_rows = con.execute(
            """
            SELECT CAST(metric_date AS VARCHAR), merchant_id
            FROM analytics.fct_anomaly_alerts
            WHERE detector_consensus IN ('ROLLING_ZSCORE', 'BOTH')
            """
        ).fetchall()
        zscore_keys = {(str(d), str(m)) for d, m in zscore_rows}

        iforest_rows = con.execute(
            """
            SELECT CAST(metric_date AS VARCHAR), merchant_id
            FROM analytics.mart_merchant_anomaly_scores
            WHERE iforest_flag = TRUE
            """
        ).fetchall()
        iforest_keys = {(str(d), str(m)) for d, m in iforest_rows}
    finally:
        con.close()

    return {
        "universe_merchant_days": len(universe_keys),
        "ground_truth_anomalous_days": len(truth_keys),
        "ensemble": _score_binary_sets(ensemble_keys, truth_keys, universe_keys),
        "rolling_zscore_only": _score_binary_sets(zscore_keys, truth_keys, universe_keys),
        "isolation_forest_raw": _score_binary_sets(iforest_keys, truth_keys, universe_keys),
    }


if __name__ == "__main__":
    report = evaluate_anomaly_detection()
    print(json.dumps(report, indent=2))
