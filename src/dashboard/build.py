"""Build a self-contained FinOps HTML dashboard from DuckDB outputs (for GitHub Pages / offline use)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from src.dashboard.export_data import export_dashboard_payload

PROJECT_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_PATH = Path(__file__).resolve().parent / "template.html"
PAYLOAD_MARKER = "__DASHBOARD_DATA_JSON__"


def build_dashboard(
    processed_dir: Path | None = None,
    raw_dir: Path | None = None,
    output_html: Path | None = None,
) -> Path:
    """Export DuckDB metrics/records into a standalone, zero-dependency HTML dashboard."""
    payload = export_dashboard_payload(processed_dir=processed_dir, raw_dir=raw_dir)
    template = TEMPLATE_PATH.read_text(encoding="utf-8")
    if PAYLOAD_MARKER not in template:
        raise ValueError(f"Template {TEMPLATE_PATH} missing placeholder {PAYLOAD_MARKER}")

    serialized = json.dumps(payload, default=str).replace("</", "<\\/")
    rendered = template.replace(PAYLOAD_MARKER, serialized, 1)

    out_path = Path(output_html or PROJECT_ROOT / "docs" / "index.html")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(rendered, encoding="utf-8")

    # Add .nojekyll alongside docs/index.html for clean GitHub Pages serving
    if out_path.name == "index.html":
        (out_path.parent / ".nojekyll").write_text("", encoding="utf-8")

    return out_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build the static GitHub Pages snapshot or launch the live PayRecon Ops server."
    )
    parser.add_argument("--processed-dir", type=Path, default=None)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output HTML path (default: docs/index.html for GitHub Pages).",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Launch the live DuckDB + dbt server (Upload + SQL Workbench + Pipeline Terminal).",
    )
    parser.add_argument("--host", default="127.0.0.1", help="Bind host when --serve is used.")
    parser.add_argument("--port", type=int, default=8501, help="Bind port when --serve is used.")
    args = parser.parse_args()

    out_path = build_dashboard(
        processed_dir=args.processed_dir,
        raw_dir=args.raw_dir,
        output_html=args.output,
    )
    print(f"Static dashboard snapshot built: {out_path}")
    if args.serve:
        from src.dashboard.server import create_server

        httpd = create_server(host=args.host, port=args.port)
        display_host = "127.0.0.1" if args.host == "0.0.0.0" else args.host
        print(f"Live PayRecon Ops server listening on http://{display_host}:{args.port}/")
        print("Press Ctrl+C to stop.")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()


if __name__ == "__main__":
    main()
