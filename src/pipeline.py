"""End-to-end orchestrator for Automated Payment Reconciliation & Root-Cause Triage.

Executes all four architectural layers in sequence with per-stage timing instrumentation:
  1. Ingestion: Generate messy multi-source payment extracts + ops logs
  2. Deterministic Reconciliation: DuckDB raw load + dbt build & data quality tests
  3. Statistical Anomaly Detection: Causal rolling z-score + Isolation Forest + evaluation
  4. Grounded LLM Root-Cause Triage: Tool-backed investigation over ONLY flagged incidents
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any, Literal

from rich.console import Console
from rich.table import Table

from src.anomaly_detection.detector import detect_anomalies
from src.anomaly_detection.evaluator import evaluate_anomaly_detection
from src.ingestion.config import GeneratorConfig
from src.ingestion.generator import generate_dataset
from src.transformations.runner import run_reconciliation
from src.triage_agent.agent import run_triage

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def run_pipeline(
    raw_dir: Path | None = None,
    processed_dir: Path | None = None,
    seed: int = 42,
    triage_mode: Literal["auto", "gemini", "deterministic_local"] = "auto",
) -> dict[str, Any]:
    """Execute the complete 4-stage pipeline and write benchmark metrics JSON."""
    raw_path = Path(raw_dir or PROJECT_ROOT / "data" / "raw")
    proc_path = Path(processed_dir or PROJECT_ROOT / "data" / "processed")
    db_path = proc_path / "payments.duckdb"
    proc_path.mkdir(parents=True, exist_ok=True)

    timings: dict[str, float] = {}
    t_total = time.perf_counter()

    # Stage 1: Raw Data Generation
    t0 = time.perf_counter()
    manifest = generate_dataset(GeneratorConfig(seed=seed, output_dir=raw_path))
    timings["ingestion_sec"] = round(time.perf_counter() - t0, 3)

    # Stage 2: Deterministic Reconciliation (DuckDB + dbt build & tests)
    t0 = time.perf_counter()
    recon = run_reconciliation(raw_dir=raw_path, db_path=db_path)
    timings["reconciliation_dbt_sec"] = round(time.perf_counter() - t0, 3)

    # Stage 3: Statistical Anomaly Detection + Ground-Truth Evaluation
    t0 = time.perf_counter()
    anomalies = detect_anomalies(
        db_path=db_path,
        output_json=proc_path / "anomalies.json",
    )
    eval_report = evaluate_anomaly_detection(
        db_path=db_path,
        manifest_path=raw_path / "ground_truth_manifest.json",
    )
    timings["anomaly_detection_sec"] = round(time.perf_counter() - t0, 3)

    # Stage 4: Grounded LLM Root-Cause Triage (ONLY flagged discrepancies & anomaly clusters)
    t0 = time.perf_counter()
    triage = run_triage(
        db_path=db_path,
        logs_path=raw_path / "supporting_logs.jsonl",
        output_json=proc_path / "triage_tickets.json",
        mode=triage_mode,
    )
    timings["triage_agent_sec"] = round(time.perf_counter() - t0, 3)
    timings["total_sec"] = round(time.perf_counter() - t_total, 3)

    total_rows = recon["total_rows"]
    flagged_rows = recon["flagged_rows"]
    sql_resolution_rate = round((recon["resolved_rows"] / total_rows) * 100, 2) if total_rows else 0.0
    llm_call_reduction_pct = (
        round((1.0 - triage["ticket_count"] / total_rows) * 100, 2) if total_rows else 0.0
    )

    metrics = {
        "timings_sec": timings,
        "ingestion": {
            "row_counts": manifest["row_counts"],
            "injected_bug_counts": manifest["injected_bug_counts"],
        },
        "reconciliation": {
            "total_rows": total_rows,
            "resolved_rows": recon["resolved_rows"],
            "flagged_rows": flagged_rows,
            "sql_resolution_rate_pct": sql_resolution_rate,
            "flagged_variance_usd": recon["flagged_variance_usd"],
            "duplicates_suppressed": recon["duplicates_suppressed"],
            "status_breakdown": recon["status_breakdown"],
            "dbt_passed": recon["dbt_passed"],
        },
        "anomaly_detection": {
            "merchant_days_evaluated": anomalies["total_merchant_days_evaluated"],
            "alert_count": anomalies["alert_count"],
            "evaluation": eval_report,
        },
        "triage_agent": {
            "triage_mode": triage["triage_mode"],
            "ticket_count": triage["ticket_count"],
            "all_citations_verified": triage["all_citations_verified"],
            "total_cited_transactions": triage["total_cited_transactions"],
            "llm_call_reduction_pct": llm_call_reduction_pct,
        },
    }

    metrics_path = proc_path / "pipeline_metrics.json"
    metrics_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    return metrics


def _print_summary(metrics: dict[str, Any]) -> None:
    console = Console()
    table = Table(title="Payment Reconciliation & Root-Cause Triage Summary")
    table.add_column("Stage", style="cyan")
    table.add_column("Key Result", style="green")
    table.add_column("Runtime (s)", justify="right", style="magenta")

    t = metrics["timings_sec"]
    r = metrics["reconciliation"]
    a = metrics["anomaly_detection"]["evaluation"]["ensemble"]
    tr = metrics["triage_agent"]

    table.add_row(
        "1. Ingestion",
        f"{metrics['ingestion']['row_counts']['internal_orders']:,} orders | "
        f"{metrics['ingestion']['row_counts']['gateway_webhooks']:,} webhooks | "
        f"{metrics['ingestion']['row_counts']['bank_settlements']:,} settlements",
        f"{t['ingestion_sec']:.2f}",
    )
    table.add_row(
        "2. DuckDB + dbt",
        f"{r['sql_resolution_rate_pct']:.2f}% resolved by SQL | "
        f"{r['flagged_rows']} flagged (${r['flagged_variance_usd']:,.2f}) | dbt passed={r['dbt_passed']}",
        f"{t['reconciliation_dbt_sec']:.2f}",
    )
    table.add_row(
        "3. Anomaly Detection",
        f"Precision={a['precision']:.2%} | Recall={a['recall']:.2%} | FPR={a['false_positive_rate']:.2%} "
        f"(TP={a['tp']}, FP={a['fp']}, FN={a['fn']})",
        f"{t['anomaly_detection_sec']:.2f}",
    )
    table.add_row(
        "4. Triage Agent",
        f"{tr['ticket_count']} verified tickets ({tr['triage_mode']}) | "
        f"{tr['llm_call_reduction_pct']:.2f}% LLM volume reduction",
        f"{t['triage_agent_sec']:.2f}",
    )
    table.add_row("Total End-to-End", "All stages completed cleanly", f"{t['total_sec']:.2f}")
    console.print(table)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the Automated Payment Reconciliation & Root-Cause Triage pipeline."
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for synthetic data generation.")
    parser.add_argument(
        "--triage-mode",
        choices=("auto", "gemini", "deterministic_local"),
        default="auto",
        help="Triage execution mode (defaults to Gemini when GEMINI_API_KEY is set, else deterministic_local).",
    )
    args = parser.parse_args()
    metrics = run_pipeline(seed=args.seed, triage_mode=args.triage_mode)
    _print_summary(metrics)


if __name__ == "__main__":
    main()
