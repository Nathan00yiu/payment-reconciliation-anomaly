"""Build a self-contained FinOps HTML dashboard from DuckDB outputs (and optionally serve locally)."""

from __future__ import annotations

import argparse
import functools
import http.server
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

    # Escape </script> defensively when embedding JSON in HTML script block
    serialized = json.dumps(payload, default=str).replace("</", "<\\/")
    rendered = template.replace(PAYLOAD_MARKER, serialized, 1)

    out_path = Path(output_html or PROJECT_ROOT / "docs" / "dashboard.html")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(rendered, encoding="utf-8")
    return out_path


def serve_dashboard(html_path: Path, port: int = 8501) -> None:
    """Serve the built dashboard directory over local HTTP."""
    directory = str(html_path.parent.resolve())
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=directory)
    with http.server.ThreadingHTTPServer(("127.0.0.1", port), handler) as httpd:
        print(f"Serving PayRecon Ops dashboard at http://127.0.0.1:{port}/{html_path.name}")
        print("Press Ctrl+C to stop.")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build (and optionally serve) the PayRecon Ops FinOps dashboard."
    )
    parser.add_argument("--processed-dir", type=Path, default=None)
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None, help="Output HTML path (default: docs/dashboard.html)")
    parser.add_argument("--serve", action="store_true", help="Serve the built dashboard on localhost.")
    parser.add_argument("--port", type=int, default=8501, help="Local port when --serve is used.")
    args = parser.parse_args()

    out_path = build_dashboard(
        processed_dir=args.processed_dir,
        raw_dir=args.raw_dir,
        output_html=args.output,
    )
    print(f"Dashboard built: {out_path}")
    if args.serve:
        serve_dashboard(out_path, port=args.port)


if __name__ == "__main__":
    main()
