"""DuckDB raw ingestion and dbt deterministic reconciliation runner."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = Path(__file__).resolve().parent / "dbt_project"


def load_raw_tables(raw_dir: Path, db_path: Path) -> dict[str, int]:
    """Load the 3 raw enterprise sources into DuckDB `raw` schema."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    orders_csv = (raw_dir / "internal_orders.csv").resolve().as_posix()
    webhooks_jsonl = (raw_dir / "gateway_webhooks.jsonl").resolve().as_posix()
    settlements_csv = (raw_dir / "bank_settlements.csv").resolve().as_posix()

    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.internal_orders AS
            SELECT * FROM read_csv_auto('{orders_csv}', header=true, all_varchar=false);
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.gateway_webhooks AS
            SELECT * FROM read_json_auto('{webhooks_jsonl}', format='newline_delimited');
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.bank_settlements AS
            SELECT * FROM read_csv_auto('{settlements_csv}', header=true, all_varchar=false);
            """
        )
        counts = {
            "internal_orders": con.execute("SELECT COUNT(*) FROM raw.internal_orders").fetchone()[0],
            "gateway_webhooks": con.execute("SELECT COUNT(*) FROM raw.gateway_webhooks").fetchone()[0],
            "bank_settlements": con.execute("SELECT COUNT(*) FROM raw.bank_settlements").fetchone()[0],
        }
    finally:
        con.close()
    return counts


def _find_dbt_executable() -> str:
    """Locate the dbt CLI inside the active Python virtual environment."""
    python_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        path = python_dir / candidate
        if path.exists():
            return str(path)
    return "dbt"


def run_dbt_build(db_path: Path) -> dict[str, Any]:
    """Execute `dbt build` (models + schema & singular tests) against DuckDB."""
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(db_path.resolve())
    dbt_bin = _find_dbt_executable()

    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--no-use-colors",
    ]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"dbt build failed (exit {proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return {
        "returncode": proc.returncode,
        "stdout": proc.stdout,
    }


def fetch_reconciliation_summary(db_path: Path) -> dict[str, Any]:
    """Query DuckDB reconciliation marts and return deterministic breakdown metrics."""
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        status_rows = con.execute(
            """
            SELECT
                reconciliation_status,
                COUNT(*) AS row_count,
                ROUND(SUM(ABS(variance_usd_cents)) / 100.0, 2) AS abs_variance_usd
            FROM analytics.fct_payment_reconciliation
            GROUP BY reconciliation_status
            ORDER BY row_count DESC
            """
        ).fetchall()

        dup_rows = con.execute(
            """
            SELECT dedup_status, COUNT(*)
            FROM analytics.stg_webhook_duplicates
            GROUP BY dedup_status
            ORDER BY dedup_status
            """
        ).fetchall()

        totals = con.execute(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE requires_llm_triage) AS flagged_rows,
                COUNT(*) FILTER (WHERE NOT requires_llm_triage) AS resolved_rows,
                ROUND(SUM(ABS(variance_usd_cents)) FILTER (WHERE requires_llm_triage) / 100.0, 2) AS flagged_variance_usd
            FROM analytics.fct_payment_reconciliation
            """
        ).fetchone()
    finally:
        con.close()

    return {
        "total_rows": totals[0],
        "flagged_rows": totals[1],
        "resolved_rows": totals[2],
        "flagged_variance_usd": float(totals[3] or 0.0),
        "status_breakdown": {
            row[0]: {"count": row[1], "abs_variance_usd": float(row[2] or 0.0)}
            for row in status_rows
        },
        "duplicates_suppressed": {row[0]: row[1] for row in dup_rows},
    }


def run_reconciliation(
    raw_dir: Path | None = None,
    db_path: Path | None = None,
) -> dict[str, Any]:
    """Load raw sources, execute dbt build + tests, and return summary statistics."""
    raw_path = Path(raw_dir or PROJECT_ROOT / "data" / "raw")
    duckdb_path = Path(db_path or PROJECT_ROOT / "data" / "processed" / "payments.duckdb")

    raw_counts = load_raw_tables(raw_path, duckdb_path)
    dbt_result = run_dbt_build(duckdb_path)
    summary = fetch_reconciliation_summary(duckdb_path)
    summary["raw_counts"] = raw_counts
    summary["dbt_passed"] = dbt_result["returncode"] == 0
    return summary


if __name__ == "__main__":
    import json

    result = run_reconciliation()
    print(json.dumps(result, indent=2))
