"""Statistical anomaly detection over daily merchant payment metrics.

Combines two complementary unsupervised detectors:
  1. Causal Rolling Robust Z-Score (14-day strictly lagging median + MAD with
     binomial/normal sampling floor) to prevent baseline contamination and
     data leakage.
  2. Multivariate Isolation Forest over standardized per-merchant residuals.

Results are persisted to DuckDB (`analytics.fct_anomaly_alerts`) and JSON.
"""

from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass
class DetectorConfig:
    window_days: int = 14
    min_history_days: int = 7
    zscore_threshold: float = 4.2
    min_refund_rate_delta: float = 0.10
    min_refund_count: int = 5
    min_lag_hours_delta: float = 18.0
    min_discrepancy_count: int = 5
    min_discrepancy_rate: float = 0.15
    iforest_contamination: float = 0.04
    iforest_random_state: int = 42


@dataclass
class AnomalyAlert:
    alert_id: str
    metric_date: str
    merchant_id: str
    region: str
    anomaly_type: str
    detector_consensus: str
    metric_name: str
    observed_value: float
    baseline_value: float
    rolling_zscore: float
    iforest_score: float
    severity: str
    order_count: int
    net_unreconciled_usd: float


def _causal_robust_stats(
    series: pd.Series, window: int, min_periods: int
) -> tuple[pd.Series, pd.Series]:
    """Compute strictly lagging rolling median and MAD-based sigma (zero look-ahead)."""
    shifted = series.shift(1)
    rolling_med = shifted.rolling(window=window, min_periods=min_periods).median()

    def _mad_sigma(arr: np.ndarray) -> float:
        med = float(np.median(arr))
        mad = float(np.median(np.abs(arr - med)))
        return 1.4826 * mad

    rolling_sigma = shifted.rolling(window=window, min_periods=min_periods).apply(
        _mad_sigma, raw=True
    )
    return rolling_med, rolling_sigma


def _causal_trimmed_mean(
    series: pd.Series, window: int, min_periods: int, trim_top_frac: float = 0.25
) -> pd.Series:
    """Strictly lagging upper-trimmed mean for sparse rates (avoids 0-median collapse & spike contamination)."""
    shifted = series.shift(1)

    def _trim(arr: np.ndarray) -> float:
        s = np.sort(arr)
        cut = max(1, math.floor(len(s) * trim_top_frac))
        kept = s[:-cut] if len(s) > cut else s
        return float(np.mean(kept))

    return shifted.rolling(window=window, min_periods=min_periods).apply(_trim, raw=True)


def compute_merchant_features(
    df: pd.DataFrame, cfg: DetectorConfig
) -> pd.DataFrame:
    """Attach causal rolling baselines and robust z-scores per merchant."""
    parts: list[pd.DataFrame] = []
    for _, grp in df.sort_values(["merchant_id", "metric_date"]).groupby("merchant_id", sort=True):
        g = grp.copy()

        # 1. Refund rate causal upper-trimmed baseline with binomial sampling variance floor
        ref_base = _causal_trimmed_mean(
            g["refund_rate"], cfg.window_days, cfg.min_history_days, trim_top_frac=0.25
        )
        p_hat = np.clip(ref_base.fillna(0.025).to_numpy(), 0.02, 0.5)
        binom_se = np.sqrt(p_hat * (1.0 - p_hat) / np.maximum(g["order_count"].to_numpy(dtype=float), 1.0))
        ref_sigma = np.maximum(binom_se, 0.025)
        g["refund_baseline"] = ref_base
        g["refund_zscore"] = (g["refund_rate"] - ref_base) / ref_sigma

        # 2. Settlement lag causal z-score
        lag_med, lag_mad_sig = _causal_robust_stats(
            g["avg_settlement_lag_hours"], cfg.window_days, cfg.min_history_days
        )
        lag_sigma = np.maximum(lag_mad_sig.fillna(0.0).to_numpy(), 2.5)
        g["lag_baseline"] = lag_med
        g["lag_zscore"] = (g["avg_settlement_lag_hours"] - lag_med) / lag_sigma

        # 3. Discrepancy rate causal z-score
        disc_med, disc_mad_sig = _causal_robust_stats(
            g["discrepancy_rate"], cfg.window_days, cfg.min_history_days
        )
        disc_sigma = np.maximum(disc_mad_sig.fillna(0.0).to_numpy(), 0.02)
        g["discrepancy_baseline"] = disc_med
        g["discrepancy_zscore"] = (g["discrepancy_rate"] - disc_med) / disc_sigma

        parts.append(g)

    enriched = pd.concat(parts, ignore_index=True)

    # Fit Isolation Forest over standardized causal residual features (post-warmup rows)
    feature_cols = [
        "refund_zscore",
        "lag_zscore",
        "discrepancy_zscore",
        "net_unreconciled_usd",
    ]
    valid_mask = enriched[["refund_zscore", "lag_zscore", "discrepancy_zscore"]].notna().all(axis=1)
    enriched["iforest_score"] = 0.0
    enriched["iforest_flag"] = False

    if int(valid_mask.sum()) >= 20:
        feat_df = enriched.loc[valid_mask, feature_cols].copy()
        feat_df["net_unreconciled_usd"] = np.log1p(np.maximum(feat_df["net_unreconciled_usd"], 0.0))
        scaler = StandardScaler()
        x_scaled = scaler.fit_transform(feat_df.to_numpy(dtype=float))

        model = IsolationForest(
            n_estimators=200,
            contamination=cfg.iforest_contamination,
            random_state=cfg.iforest_random_state,
        )
        preds = model.fit_predict(x_scaled)
        # Negate decision_function so higher score == more anomalous
        scores = -model.decision_function(x_scaled)

        enriched.loc[valid_mask, "iforest_score"] = np.round(scores, 4)
        enriched.loc[valid_mask, "iforest_flag"] = preds == -1

    return enriched


def detect_anomalies(
    db_path: Path | None = None,
    output_json: Path | None = None,
    config: DetectorConfig | None = None,
) -> dict[str, Any]:
    """Run rolling z-score and Isolation Forest detection, persist alerts, and return summary."""
    cfg = config or DetectorConfig()
    duckdb_path = Path(db_path or PROJECT_ROOT / "data" / "processed" / "payments.duckdb")
    json_path = Path(output_json or PROJECT_ROOT / "data" / "processed" / "anomalies.json")

    con = duckdb.connect(str(duckdb_path))
    try:
        df = con.execute(
            """
            SELECT
                CAST(metric_date AS VARCHAR) AS metric_date,
                merchant_id,
                region,
                order_count,
                gross_volume_usd,
                refunded_order_count,
                refund_rate,
                avg_settlement_lag_hours,
                p95_settlement_lag_hours,
                discrepancy_count,
                discrepancy_rate,
                net_unreconciled_usd
            FROM analytics.mart_daily_merchant_metrics
            ORDER BY merchant_id, metric_date
            """
        ).fetchdf()

        enriched = compute_merchant_features(df, cfg)

        alerts: list[AnomalyAlert] = []
        alert_counter = 0

        for row in enriched.itertuples(index=False):
            if pd.isna(row.refund_zscore):
                continue

            triggered: list[tuple[str, str, float, float, float]] = []

            # Rule 1: Refund rate spike (z-score + absolute rate lift + minimum refunded count guard)
            if (
                row.refund_zscore >= cfg.zscore_threshold
                and (row.refund_rate - row.refund_baseline) >= cfg.min_refund_rate_delta
                and int(row.refunded_order_count) >= cfg.min_refund_count
            ):
                triggered.append(
                    (
                        "REFUND_RATE_SPIKE",
                        "refund_rate",
                        float(row.refund_rate),
                        float(row.refund_baseline),
                        float(row.refund_zscore),
                    )
                )

            # Rule 2: Settlement delay drift
            if (
                row.lag_zscore >= cfg.zscore_threshold
                and (row.avg_settlement_lag_hours - row.lag_baseline) >= cfg.min_lag_hours_delta
            ):
                triggered.append(
                    (
                        "SETTLEMENT_DELAY_DRIFT",
                        "avg_settlement_lag_hours",
                        float(row.avg_settlement_lag_hours),
                        float(row.lag_baseline),
                        float(row.lag_zscore),
                    )
                )

            # Rule 3: Discrepancy rate spike (systematic fee bug or dropped settlement batch)
            if (
                row.discrepancy_zscore >= cfg.zscore_threshold
                and row.discrepancy_count >= cfg.min_discrepancy_count
                and row.discrepancy_rate >= cfg.min_discrepancy_rate
            ):
                triggered.append(
                    (
                        "DISCREPANCY_RATE_SPIKE",
                        "discrepancy_rate",
                        float(row.discrepancy_rate),
                        float(row.discrepancy_baseline),
                        float(row.discrepancy_zscore),
                    )
                )

            # Emit z-score (+ optional Isolation Forest consensus) alerts
            if triggered:
                for anomaly_type, metric_name, obs, base, zval in triggered:
                    alert_counter += 1
                    consensus = "BOTH" if bool(row.iforest_flag) else "ROLLING_ZSCORE"
                    severity = "P1" if (zval >= 8.0 or float(row.net_unreconciled_usd) >= 500.0) else "P2"
                    alerts.append(
                        AnomalyAlert(
                            alert_id=f"ANOM-{alert_counter:04d}",
                            metric_date=str(row.metric_date),
                            merchant_id=str(row.merchant_id),
                            region=str(row.region),
                            anomaly_type=anomaly_type,
                            detector_consensus=consensus,
                            metric_name=metric_name,
                            observed_value=round(obs, 4),
                            baseline_value=round(base, 4),
                            rolling_zscore=round(zval, 2),
                            iforest_score=round(float(row.iforest_score), 4),
                            severity=severity,
                            order_count=int(row.order_count),
                            net_unreconciled_usd=round(float(row.net_unreconciled_usd), 2),
                        )
                    )
            elif bool(row.iforest_flag) and float(row.iforest_score) >= 0.08:
                # High-confidence multivariate Isolation Forest outlier not caught by univariate z-score
                max_z = max(
                    float(row.refund_zscore),
                    float(row.lag_zscore),
                    float(row.discrepancy_zscore),
                )
                if max_z >= 2.8:
                    alert_counter += 1
                    alerts.append(
                        AnomalyAlert(
                            alert_id=f"ANOM-{alert_counter:04d}",
                            metric_date=str(row.metric_date),
                            merchant_id=str(row.merchant_id),
                            region=str(row.region),
                            anomaly_type="MULTIVARIATE_OUTLIER",
                            detector_consensus="ISOLATION_FOREST",
                            metric_name="multivariate_composite",
                            observed_value=round(float(row.iforest_score), 4),
                            baseline_value=0.0,
                            rolling_zscore=round(max_z, 2),
                            iforest_score=round(float(row.iforest_score), 4),
                            severity="P3",
                            order_count=int(row.order_count),
                            net_unreconciled_usd=round(float(row.net_unreconciled_usd), 2),
                        )
                    )

        alerts_df = pd.DataFrame([asdict(a) for a in alerts]) if alerts else pd.DataFrame(
            columns=[
                "alert_id",
                "metric_date",
                "merchant_id",
                "region",
                "anomaly_type",
                "detector_consensus",
                "metric_name",
                "observed_value",
                "baseline_value",
                "rolling_zscore",
                "iforest_score",
                "severity",
                "order_count",
                "net_unreconciled_usd",
            ]
        )

        # Persist to DuckDB
        con.register("alerts_df_view", alerts_df)
        con.execute("CREATE OR REPLACE TABLE analytics.fct_anomaly_alerts AS SELECT * FROM alerts_df_view;")
        con.unregister("alerts_df_view")

        # Also persist full scored merchant-day diagnostics for evaluation & audit
        con.register("scored_df_view", enriched)
        con.execute(
            "CREATE OR REPLACE TABLE analytics.mart_merchant_anomaly_scores AS SELECT * FROM scored_df_view;"
        )
        con.unregister("scored_df_view")
    finally:
        con.close()

    json_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "total_merchant_days_evaluated": len(enriched),
        "alert_count": len(alerts),
        "alerts": [asdict(a) for a in alerts],
    }
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


if __name__ == "__main__":
    result = detect_anomalies()
    print(f"Evaluated {result['total_merchant_days_evaluated']} merchant-days -> {result['alert_count']} alerts")
    for alert in result["alerts"]:
        print(
            f"  {alert['alert_id']} | {alert['metric_date']} | {alert['merchant_id']} ({alert['region']}) | "
            f"{alert['anomaly_type']} | z={alert['rolling_zscore']} | iforest={alert['iforest_score']} | {alert['detector_consensus']}"
        )
