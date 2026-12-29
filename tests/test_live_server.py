"""Tests for the live server, sandboxed DuckDB SQL workbench, allowlisted CLI, and file upload."""

from __future__ import annotations

import http.client
import json
import os
import threading
from pathlib import Path
from typing import Any

import pytest

from src.dashboard.console_engine import execute_console_command, execute_readonly_sql
from src.dashboard.server import LiveDashboardState, create_server


def test_sql_workbench_executes_readonly_queries(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    res = execute_readonly_sql(
        db_path,
        "SELECT reconciliation_status, COUNT(*) AS cnt FROM analytics.fct_payment_reconciliation GROUP BY 1",
    )
    assert res["ok"] is True
    assert res["columns"] == ["reconciliation_status", "cnt"]
    assert res["row_count"] >= 5


@pytest.mark.parametrize(
    "bad_sql",
    [
        "DROP TABLE analytics.fct_payment_reconciliation",
        "DELETE FROM analytics.fct_payment_reconciliation",
        "INSERT INTO analytics.fct_payment_reconciliation VALUES (1)",
        "SELECT 1; DROP TABLE analytics.fct_payment_reconciliation",
        "COPY (SELECT 1) TO 'evil.csv'",
        "ATTACH 'other.duckdb' AS other",
        "SELECT * FROM read_csv_auto('data/raw/internal_orders.csv')",
        "SELECT * FROM glob('*')",
    ],
)
def test_sql_workbench_blocks_writes_and_external_file_reads(
    pipeline_artifacts: dict[str, Any], bad_sql: str
) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    res = execute_readonly_sql(db_path, bad_sql)
    assert res["ok"] is False
    assert "error" in res


def test_pipeline_console_allowlist_and_commands(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    raw_dir: Path = pipeline_artifacts["raw_dir"]
    proc_dir: Path = pipeline_artifacts["processed_dir"]

    help_res = execute_console_command("help", db_path, raw_dir, proc_dir)
    assert help_res["ok"] is True
    assert "dbt test" in help_res["output"]

    tables_res = execute_console_command("tables", db_path, raw_dir, proc_dir)
    assert tables_res["ok"] is True
    assert "fct_payment_reconciliation" in tables_res["output"]

    schema_res = execute_console_command(
        "schema analytics.fct_payment_reconciliation", db_path, raw_dir, proc_dir
    )
    assert schema_res["ok"] is True
    assert "variance_usd_cents" in schema_res["output"]

    dbt_res = execute_console_command("dbt test", db_path, raw_dir, proc_dir)
    assert dbt_res["ok"] is True

    # Arbitrary shell commands must be rejected
    blocked = execute_console_command("rm -rf /", db_path, raw_dir, proc_dir)
    assert blocked["ok"] is False
    assert "not permitted" in blocked["output"]


def _http_json(port: int, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            conn.request("POST", path, body=body, headers={"Content-Type": "application/json"})
        else:
            conn.request("GET", path)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8")
        return resp.status, json.loads(raw)
    finally:
        conn.close()


def test_live_http_server_upload_sql_console_and_reset(
    pipeline_artifacts: dict[str, Any], tmp_path: Path
) -> None:
    os.environ["PAYRECON_QUIET_HTTP"] = "1"
    state = LiveDashboardState(
        default_raw_dir=pipeline_artifacts["raw_dir"],
        default_processed_dir=pipeline_artifacts["processed_dir"],
        uploads_root=tmp_path / "uploads",
    )
    httpd = create_server(host="127.0.0.1", port=0, state=state)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()

    try:
        # 1. Health check
        code, health = _http_json(port, "/api/health")
        assert code == 200
        assert health["live_server"] is True

        # 2. Sandboxed SQL endpoint
        code, sql_res = _http_json(
            port,
            "/api/sql",
            {"sql": "SELECT COUNT(*) AS n FROM analytics.fct_payment_reconciliation"},
        )
        assert code == 200
        assert sql_res["ok"] is True
        assert sql_res["rows"][0][0] > 10000

        # 3. Blocked SQL returns HTTP 400
        code, bad_res = _http_json(port, "/api/sql", {"sql": "DROP TABLE analytics.stg_orders"})
        assert code == 400
        assert bad_res["ok"] is False

        # 4. Console endpoint
        code, cli_res = _http_json(port, "/api/console", {"command": "tables"})
        assert code == 200
        assert cli_res["ok"] is True

        # 5. Live Upload endpoint (2 orders: 1 matched, 1 missing settlement)
        orders_csv = (
            "order_id,merchant_id,customer_id,region,currency,gross_amount_minor,expected_fx_rate,"
            "expected_usd_cents,expected_fee_usd_cents,expected_net_usd_cents,order_status,created_at_utc\n"
            "ORD-UP-1,MERCH_UP,C1,US,USD,10000,1.000000,10000,320,9680,PAID,2026-03-10T10:00:00Z\n"
            "ORD-UP-2,MERCH_UP,C2,US,USD,5000,1.000000,5000,175,4825,PAID,2026-03-10T11:00:00Z\n"
        )
        webhooks_jsonl = (
            json.dumps(
                {
                    "event_id": "EVT-UP-1",
                    "event_type": "payment.captured",
                    "created_at": "2026-03-10T10:01:00Z",
                    "delivery_attempt": 1,
                    "gateway": "stripe",
                    "payload": {
                        "gateway_tx_id": "GTX-UP-1",
                        "order_id": "ORD-UP-1",
                        "merchant_id": "MERCH_UP",
                        "region": "US",
                        "currency": "USD",
                        "amount_minor": 10000,
                        "fx_rate": 1.0,
                        "amount_usd_cents": 10000,
                        "fee_usd_cents": 320,
                        "refund_seq": 0,
                        "reason": "capture",
                    },
                }
            )
            + "\n"
            + json.dumps(
                {
                    "event_id": "EVT-UP-2",
                    "event_type": "payment.captured",
                    "created_at": "2026-03-10T11:01:00Z",
                    "delivery_attempt": 1,
                    "gateway": "stripe",
                    "payload": {
                        "gateway_tx_id": "GTX-UP-2",
                        "order_id": "ORD-UP-2",
                        "merchant_id": "MERCH_UP",
                        "region": "US",
                        "currency": "USD",
                        "amount_minor": 5000,
                        "fx_rate": 1.0,
                        "amount_usd_cents": 5000,
                        "fee_usd_cents": 175,
                        "refund_seq": 0,
                        "reason": "capture",
                    },
                }
            )
            + "\n"
        )
        settlements_csv = (
            "settlement_id,batch_id,bank_name,bank_timezone,order_id,gateway_tx_id,merchant_id,region,"
            "settlement_currency,settled_gross_usd_cents,settled_fee_usd_cents,settled_refund_usd_cents,"
            "settled_net_usd_cents,bank_fx_rate,settled_at_local,settlement_date_local\n"
            "SET-UP-1,B-1,BANK_US,America/New_York,ORD-UP-1,GTX-UP-1,MERCH_UP,US,USD,10000,320,0,9680,1.000000,2026-03-11 09:00:00,2026-03-11\n"
        )
        code, up_res = _http_json(
            port,
            "/api/upload",
            {
                "orders_csv": orders_csv,
                "webhooks_jsonl": webhooks_jsonl,
                "settlements_csv": settlements_csv,
            },
        )
        assert code == 200
        assert up_res["ok"] is True
        assert up_res["data"]["metrics"]["reconciliation"]["total_rows"] == 2
        assert up_res["data"]["metrics"]["reconciliation"]["flagged_rows"] == 1
        assert up_res["data"]["metrics"]["triage_agent"]["ticket_count"] == 1

        # 6. Verify SQL workbench now queries the newly uploaded dataset!
        code, sql_up = _http_json(
            port,
            "/api/sql",
            {"sql": "SELECT order_id FROM analytics.fct_payment_reconciliation WHERE requires_llm_triage = TRUE"},
        )
        assert code == 200
        assert sql_up["rows"] == [["ORD-UP-2"]]

        # 7. Reset back to 60-day benchmark
        code, rst = _http_json(port, "/api/reset", {})
        assert code == 200
        assert rst["data"]["metrics"]["reconciliation"]["total_rows"] > 10000
    finally:
        httpd.shutdown()
        httpd.server_close()
