"""Tests for the FinOps HTML dashboard builder."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from src.dashboard.build import PAYLOAD_MARKER, build_dashboard


def test_dashboard_html_builds_with_real_duckdb_payload(
    pipeline_artifacts: dict[str, Any], tmp_path: Path
) -> None:
    out_html = tmp_path / "dashboard.html"
    built = build_dashboard(
        processed_dir=pipeline_artifacts["processed_dir"],
        raw_dir=pipeline_artifacts["raw_dir"],
        output_html=out_html,
    )

    assert built.exists()
    html = built.read_text(encoding="utf-8")
    assert PAYLOAD_MARKER not in html
    assert "PayRecon Ops" in html

    match = re.search(
        r'<script id="dashboard-data" type="application/json">(.*?)</script>',
        html,
        flags=re.DOTALL,
    )
    assert match is not None, "Embedded JSON payload script tag missing"
    payload = json.loads(match.group(1).replace("<\\/", "</"))

    assert payload["metrics"]["reconciliation"]["dbt_passed"] is True
    assert len(payload["daily_totals"]) == 60
    assert len(payload["merchants"]) == 8
    assert len(payload["tickets"]) >= 6
    assert len(payload["ledger_rows"]) >= 82
