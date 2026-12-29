"""Live HTTP server for PayRecon Ops: Real-data upload, DuckDB SQL workbench, and CLI console.

Zero external web framework dependencies (built on Python's ThreadingHTTPServer).
Ready for local runs (`uv run python -m src.dashboard.server`) or Docker / Render / Fly.io deployment.
"""

from __future__ import annotations

import argparse
import http.server
import json
import os
import threading
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src.dashboard.build import PAYLOAD_MARKER, TEMPLATE_PATH
from src.dashboard.console_engine import execute_console_command, execute_readonly_sql
from src.dashboard.export_data import export_dashboard_payload
from src.pipeline import run_pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAX_UPLOAD_BYTES = 20 * 1024 * 1024  # 20 MB per request


class LiveDashboardState:
    """Thread-safe workspace state switching between default benchmark and uploaded real data."""

    def __init__(
        self,
        default_raw_dir: Path | None = None,
        default_processed_dir: Path | None = None,
        uploads_root: Path | None = None,
    ) -> None:
        self.default_raw_dir = Path(default_raw_dir or PROJECT_ROOT / "data" / "raw")
        self.default_processed_dir = Path(default_processed_dir or PROJECT_ROOT / "data" / "processed")
        self.uploads_root = Path(uploads_root or PROJECT_ROOT / "data" / "uploads" / "latest")

        self.active_raw_dir = self.default_raw_dir
        self.active_processed_dir = self.default_processed_dir
        self.active_source_label = "60-Day Benchmark (seed=42)"
        self.lock = threading.Lock()

    @property
    def active_db_path(self) -> Path:
        return self.active_processed_dir / "payments.duckdb"

    def ensure_initialized(self) -> None:
        """Bootstrap the default benchmark dataset if DuckDB has not been generated yet."""
        if not (self.default_processed_dir / "payments.duckdb").exists():
            run_pipeline(
                raw_dir=self.default_raw_dir,
                processed_dir=self.default_processed_dir,
                seed=42,
                triage_mode="auto",
                skip_generate=False,
            )

    def get_payload(self) -> dict[str, Any]:
        with self.lock:
            payload = export_dashboard_payload(
                processed_dir=self.active_processed_dir,
                raw_dir=self.active_raw_dir,
            )
            payload["server_meta"] = {
                "live_server": True,
                "active_source_label": self.active_source_label,
            }
            return payload

    def run_uploaded_data(
        self,
        orders_csv: str,
        webhooks_jsonl: str,
        settlements_csv: str,
        logs_jsonl: str = "",
        source_label: str = "Uploaded Custom Dataset",
    ) -> dict[str, Any]:
        """Persist uploaded files to an isolated workspace and run Stages 2-4 live."""
        with self.lock:
            raw_dir = self.uploads_root / "raw"
            proc_dir = self.uploads_root / "processed"
            raw_dir.mkdir(parents=True, exist_ok=True)
            proc_dir.mkdir(parents=True, exist_ok=True)

            (raw_dir / "internal_orders.csv").write_text(orders_csv, encoding="utf-8")
            (raw_dir / "gateway_webhooks.jsonl").write_text(webhooks_jsonl, encoding="utf-8")
            (raw_dir / "bank_settlements.csv").write_text(settlements_csv, encoding="utf-8")

            logs_file = raw_dir / "supporting_logs.jsonl"
            if logs_jsonl.strip():
                logs_file.write_text(logs_jsonl, encoding="utf-8")
            elif logs_file.exists():
                logs_file.unlink()

            # Remove any stale ground-truth manifest from previous runs
            gt_file = raw_dir / "ground_truth_manifest.json"
            if gt_file.exists():
                gt_file.unlink()

            run_pipeline(
                raw_dir=raw_dir,
                processed_dir=proc_dir,
                skip_generate=True,
                triage_mode="auto",
            )
            self.active_raw_dir = raw_dir
            self.active_processed_dir = proc_dir
            self.active_source_label = source_label

            payload = export_dashboard_payload(processed_dir=proc_dir, raw_dir=raw_dir)
            payload["server_meta"] = {
                "live_server": True,
                "active_source_label": self.active_source_label,
            }
            return payload

    def run_reconcile_seed(self, seed: int) -> dict[str, Any]:
        with self.lock:
            summary = run_pipeline(
                raw_dir=self.default_raw_dir,
                processed_dir=self.default_processed_dir,
                seed=seed,
                triage_mode="auto",
                skip_generate=False,
            )
            self.active_raw_dir = self.default_raw_dir
            self.active_processed_dir = self.default_processed_dir
            self.active_source_label = f"60-Day Benchmark (seed={seed})"
            return summary

    def reset_to_benchmark(self) -> dict[str, Any]:
        with self.lock:
            self.active_raw_dir = self.default_raw_dir
            self.active_processed_dir = self.default_processed_dir
            self.active_source_label = "60-Day Benchmark (seed=42)"
            payload = export_dashboard_payload(
                processed_dir=self.active_processed_dir,
                raw_dir=self.active_raw_dir,
            )
            payload["server_meta"] = {
                "live_server": True,
                "active_source_label": self.active_source_label,
            }
            return payload


def make_handler(state: LiveDashboardState) -> type[http.server.BaseHTTPRequestHandler]:
    class DashboardHTTPHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            # Keep server stdout clean during tests & production
            if os.environ.get("PAYRECON_QUIET_HTTP") != "1":
                super().log_message(format, *args)

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(encoded)

        def _send_html(self, status: int, html: str) -> None:
            encoded = html.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(encoded)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            if length > MAX_UPLOAD_BYTES:
                raise ValueError(f"Payload exceeds {MAX_UPLOAD_BYTES // (1024 * 1024)} MB limit.")
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            if path in ("/", "/index.html", "/dashboard.html"):
                payload = state.get_payload()
                template = TEMPLATE_PATH.read_text(encoding="utf-8")
                serialized = json.dumps(payload, default=str).replace("</", "<\\/")
                self._send_html(200, template.replace(PAYLOAD_MARKER, serialized, 1))
                return

            if path == "/api/health":
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "live_server": True,
                        "active_source_label": state.active_source_label,
                    },
                )
                return

            if path == "/api/data":
                self._send_json(200, state.get_payload())
                return

            self._send_json(404, {"error": f"Not found: {path}"})

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            try:
                body = self._read_json_body()
            except (ValueError, json.JSONDecodeError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return

            if path == "/api/sql":
                sql = str(body.get("sql", ""))
                with state.lock:
                    result = execute_readonly_sql(state.active_db_path, sql)
                self._send_json(200 if result["ok"] else 400, result)
                return

            if path == "/api/console":
                command = str(body.get("command", ""))
                result = execute_console_command(
                    command=command,
                    db_path=state.active_db_path,
                    raw_dir=state.active_raw_dir,
                    processed_dir=state.active_processed_dir,
                    on_reconcile_seed=state.run_reconcile_seed,
                )
                self._send_json(200 if result["ok"] else 400, result)
                return

            if path == "/api/upload":
                orders_csv = str(body.get("orders_csv", ""))
                webhooks_jsonl = str(body.get("webhooks_jsonl", ""))
                settlements_csv = str(body.get("settlements_csv", ""))
                logs_jsonl = str(body.get("logs_jsonl", ""))
                if not orders_csv.strip() or not webhooks_jsonl.strip() or not settlements_csv.strip():
                    self._send_json(
                        400,
                        {
                            "ok": False,
                            "error": "All 3 files (internal_orders.csv, gateway_webhooks.jsonl, bank_settlements.csv) are required.",
                        },
                    )
                    return
                try:
                    payload = state.run_uploaded_data(
                        orders_csv=orders_csv,
                        webhooks_jsonl=webhooks_jsonl,
                        settlements_csv=settlements_csv,
                        logs_jsonl=logs_jsonl,
                    )
                    self._send_json(200, {"ok": True, "data": payload})
                except Exception as exc:  # noqa: BLE001
                    self._send_json(400, {"ok": False, "error": str(exc)})
                return

            if path == "/api/reset":
                payload = state.reset_to_benchmark()
                self._send_json(200, {"ok": True, "data": payload})
                return

            self._send_json(404, {"ok": False, "error": f"Not found: {path}"})

    return DashboardHTTPHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 8501,
    state: LiveDashboardState | None = None,
) -> http.server.ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer bound to host:port."""
    srv_state = state or LiveDashboardState()
    srv_state.ensure_initialized()
    return http.server.ThreadingHTTPServer((host, port), make_handler(srv_state))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the live PayRecon Ops FinOps server (Upload + DuckDB SQL Workbench + CLI Console)."
    )
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8501")))
    args = parser.parse_args()

    httpd = create_server(host=args.host, port=args.port)
    display_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
    print(f"PayRecon Ops live server listening on http://{display_host}:{args.port}/")
    print("Endpoints: / (Dashboard) · /api/upload · /api/sql · /api/console · /api/reset")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
