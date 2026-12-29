"""Sandboxed read-only DuckDB SQL workbench and allowlisted Pipeline CLI engine.

Security boundaries:
  1. SQL Workbench: single-statement read-only whitelist + regex blocklist +
     DuckDB engine-level `read_only=True` and `enable_external_access=false`
     (prevents writes AND arbitrary host filesystem reads via `read_csv`/`glob`).
  2. Pipeline Console: strict allowlisted command dispatcher — never invokes a
     system shell (`shell=True`) or arbitrary Python execution.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import time
from pathlib import Path
from typing import Any

import duckdb

from src.transformations.runner import DBT_PROJECT_DIR, _find_dbt_executable
from src.triage_agent.tools import TriageToolbox

ALLOWED_SQL_PREFIXES = ("SELECT", "WITH", "SHOW", "DESCRIBE", "SUMMARIZE", "EXPLAIN")
FORBIDDEN_SQL_PATTERN = re.compile(
    r"\b("
    r"INSERT|UPDATE|DELETE|MERGE|REPLACE|DROP|CREATE|ALTER|TRUNCATE|"
    r"ATTACH|DETACH|COPY|EXPORT|IMPORT|INSTALL|LOAD|PRAGMA|SET|RESET|CALL|"
    r"READ_CSV|READ_CSV_AUTO|READ_JSON|READ_JSON_AUTO|READ_PARQUET|READ_TEXT|READ_BLOB|"
    r"GLOB|HTTPFS|POSTGRES_ATTACH|SQLITE_ATTACH"
    r")\b",
    re.IGNORECASE,
)
SAFE_TABLE_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def _strip_sql_comments(sql: str) -> str:
    """Remove -- line comments and /* */ block comments for safe inspection."""
    no_block = re.sub(r"/\*.*?\*/", " ", sql, flags=re.DOTALL)
    no_line = re.sub(r"--[^\n]*", " ", no_block)
    return no_line.strip()


def execute_readonly_sql(
    db_path: Path,
    sql: str,
    max_rows: int = 200,
) -> dict[str, Any]:
    """Execute a strictly read-only, filesystem-isolated DuckDB SQL query."""
    cleaned = _strip_sql_comments(sql).rstrip(";").strip()
    if not cleaned:
        return {"ok": False, "error": "Query is empty. Enter a SELECT, WITH, SHOW, or DESCRIBE query."}

    if ";" in cleaned:
        return {"ok": False, "error": "Multi-statement SQL is disabled. Run one read-only statement at a time."}

    first_token = cleaned.split(None, 1)[0].upper()
    if first_token not in ALLOWED_SQL_PREFIXES:
        return {
            "ok": False,
            "error": f"Blocked statement starting with '{first_token}'. Only {', '.join(ALLOWED_SQL_PREFIXES)} are allowed.",
        }

    forbidden = FORBIDDEN_SQL_PATTERN.search(cleaned)
    if forbidden:
        return {
            "ok": False,
            "error": f"Blocked keyword '{forbidden.group(0).upper()}'. Only read-only queries against existing warehouse tables are permitted.",
        }

    t0 = time.perf_counter()
    con = duckdb.connect(
        str(db_path),
        read_only=True,
        config={"enable_external_access": "false"},
    )
    try:
        cur = con.execute(cleaned)
        columns = [desc[0] for desc in cur.description] if cur.description else []
        fetched = cur.fetchmany(max_rows + 1)
        truncated = len(fetched) > max_rows
        rows_raw = fetched[:max_rows]
        rows = [[_serialize_cell(val) for val in row] for row in rows_raw]
    except duckdb.Error as exc:
        return {
            "ok": False,
            "error": f"DuckDB error: {exc}",
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }
    finally:
        con.close()

    return {
        "ok": True,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "truncated": truncated,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
    }


def _serialize_cell(value: Any) -> Any:
    if value is None or isinstance(value, (int, float, bool, str)):
        return value
    return str(value)


def _format_ascii_table(columns: list[str], rows: list[list[Any]], max_col_width: int = 38) -> str:
    if not columns:
        return "(no columns)"
    str_rows = [
        [("" if c is None else str(c))[:max_col_width] for c in row]
        for row in rows
    ]
    widths = [len(col) for col in columns]
    for r in str_rows:
        for i, cell in enumerate(r):
            widths[i] = max(widths[i], len(cell))

    header = " | ".join(col.ljust(widths[i]) for i, col in enumerate(columns))
    sep = "-+-".join("-" * widths[i] for i in range(len(columns)))
    body = [
        " | ".join(cell.ljust(widths[i]) for i, cell in enumerate(r))
        for r in str_rows
    ]
    return "\n".join([header, sep, *body])


def _run_dbt_test(db_path: Path) -> tuple[bool, str]:
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(db_path.resolve())
    dbt_bin = _find_dbt_executable()
    cmd = [
        dbt_bin,
        "test",
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--no-use-colors",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, check=False, timeout=60)
    out = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
    return proc.returncode == 0, out.strip()


HELP_TEXT = """PayRecon Ops — Allowlisted Pipeline Console
──────────────────────────────────────────────────────────────────────
  help                       Show available commands
  tables                     List raw.* and analytics.* tables with row counts
  schema <schema.table>      Inspect column names and DuckDB types
  inspect <ORDER_ID>         Full cross-system timeline (order + webhooks + bank + logs)
  metrics                    Print current run summary (SQL resolution, FPR, runtime)
  dbt test                   Execute live dbt schema & exact-balance tests against DuckDB
  reconcile [--seed N]       Re-run full 4-stage synthetic benchmark & hot-reload dashboard
  sql <SELECT ...>           Run a sandboxed read-only DuckDB SQL query inline

Security: Arbitrary shell commands and file/write SQL operations are disabled."""


def execute_console_command(
    command: str,
    db_path: Path,
    raw_dir: Path,
    processed_dir: Path,
    on_reconcile_seed: Any | None = None,
) -> dict[str, Any]:
    """Execute a safe, allowlisted console command and return terminal output."""
    text = command.strip()
    if not text:
        return {"ok": True, "output": "", "refresh_required": False, "elapsed_ms": 0.0}

    t0 = time.perf_counter()

    # Inline SQL shortcut (`sql SELECT ...`)
    if text.lower().startswith("sql "):
        res = execute_readonly_sql(db_path, text[4:], max_rows=50)
        if not res["ok"]:
            return {
                "ok": False,
                "output": res["error"],
                "refresh_required": False,
                "elapsed_ms": res.get("elapsed_ms", 0.0),
            }
        table_txt = _format_ascii_table(res["columns"], res["rows"])
        footer = f"\n({res['row_count']} rows{' — truncated' if res['truncated'] else ''} in {res['elapsed_ms']} ms)"
        return {
            "ok": True,
            "output": table_txt + footer,
            "refresh_required": False,
            "elapsed_ms": res["elapsed_ms"],
        }

    try:
        tokens = shlex.split(text)
    except ValueError as exc:
        return {"ok": False, "output": f"Parse error: {exc}", "refresh_required": False, "elapsed_ms": 0.0}

    cmd = tokens[0].lower()
    args = tokens[1:]

    if cmd == "help":
        return {"ok": True, "output": HELP_TEXT, "refresh_required": False, "elapsed_ms": 0.1}

    if cmd == "tables":
        res = execute_readonly_sql(
            db_path,
            "SELECT database_name, schema_name, table_name, estimated_size AS rows "
            "FROM duckdb_tables() ORDER BY schema_name, table_name",
        )
        if not res["ok"]:
            return {"ok": False, "output": res["error"], "refresh_required": False, "elapsed_ms": 0.0}
        return {
            "ok": True,
            "output": _format_ascii_table(res["columns"], res["rows"]),
            "refresh_required": False,
            "elapsed_ms": res["elapsed_ms"],
        }

    if cmd == "schema":
        if not args or not SAFE_TABLE_PATTERN.match(args[0]):
            return {
                "ok": False,
                "output": "Usage: schema <schema.table>  (e.g. schema analytics.fct_payment_reconciliation)",
                "refresh_required": False,
                "elapsed_ms": 0.0,
            }
        res = execute_readonly_sql(db_path, f"DESCRIBE {args[0]}")
        if not res["ok"]:
            return {"ok": False, "output": res["error"], "refresh_required": False, "elapsed_ms": 0.0}
        return {
            "ok": True,
            "output": _format_ascii_table(res["columns"], res["rows"]),
            "refresh_required": False,
            "elapsed_ms": res["elapsed_ms"],
        }

    if cmd == "inspect":
        if not args:
            return {
                "ok": False,
                "output": "Usage: inspect <ORDER_ID>  (e.g. inspect ORD-0109440)",
                "refresh_required": False,
                "elapsed_ms": 0.0,
            }
        toolbox = TriageToolbox(db_path=db_path, logs_path=raw_dir / "supporting_logs.jsonl")
        timeline = toolbox.get_transaction_timeline(args[0])
        if timeline["reconciliation"] is None:
            return {
                "ok": False,
                "output": f"Order '{args[0]}' not found in analytics.fct_payment_reconciliation.",
                "refresh_required": False,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
            }
        return {
            "ok": True,
            "output": json.dumps(timeline, indent=2, default=str),
            "refresh_required": False,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }

    if cmd == "metrics":
        metrics_file = processed_dir / "pipeline_metrics.json"
        if not metrics_file.exists():
            return {"ok": False, "output": "pipeline_metrics.json not found.", "refresh_required": False, "elapsed_ms": 0.0}
        data = json.loads(metrics_file.read_text(encoding="utf-8"))
        return {
            "ok": True,
            "output": json.dumps(data, indent=2),
            "refresh_required": False,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }

    if cmd == "dbt" and args == ["test"]:
        ok, output = _run_dbt_test(db_path)
        return {
            "ok": ok,
            "output": output,
            "refresh_required": False,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }

    if cmd == "reconcile":
        seed = 42
        if len(args) == 2 and args[0] == "--seed":
            try:
                seed = int(args[1])
            except ValueError:
                return {"ok": False, "output": "Invalid --seed integer.", "refresh_required": False, "elapsed_ms": 0.0}
        elif args:
            return {"ok": False, "output": "Usage: reconcile [--seed N]", "refresh_required": False, "elapsed_ms": 0.0}

        if on_reconcile_seed is None:
            return {"ok": False, "output": "Reconcile callback not configured.", "refresh_required": False, "elapsed_ms": 0.0}
        summary = on_reconcile_seed(seed)
        r = summary["reconciliation"]
        t = summary["timings_sec"]
        msg = (
            f"Reconciled synthetic benchmark (seed={seed}) in {t['total_sec']:.2f}s.\n"
            f"  SQL auto-resolved: {r['sql_resolution_rate_pct']:.2f}% ({r['resolved_rows']}/{r['total_rows']})\n"
            f"  Flagged exceptions: {r['flagged_rows']} (${r['flagged_variance_usd']:,.2f})\n"
            f"  dbt build & tests: {'PASS' if r['dbt_passed'] else 'FAIL'}\n"
            f"  Verified tickets:  {summary['triage_agent']['ticket_count']}"
        )
        return {
            "ok": True,
            "output": msg,
            "refresh_required": True,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        }

    return {
        "ok": False,
        "output": f"Command '{cmd}' is not permitted in the allowlisted console. Type 'help' to see supported commands.",
        "refresh_required": False,
        "elapsed_ms": 0.0,
    }
