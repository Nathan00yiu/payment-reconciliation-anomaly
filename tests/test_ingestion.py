"""Tests for Milestone 1: Multi-source payment data generator and bug injection."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.ingestion.config import GeneratorConfig
from src.ingestion.generator import generate_dataset


def test_raw_files_and_manifest_created(pipeline_artifacts: dict[str, Any]) -> None:
    raw_dir: Path = pipeline_artifacts["raw_dir"]
    expected_files = [
        "internal_orders.csv",
        "gateway_webhooks.jsonl",
        "bank_settlements.csv",
        "supporting_logs.jsonl",
        "ground_truth_manifest.json",
    ]
    for fname in expected_files:
        fpath = raw_dir / fname
        assert fpath.exists(), f"Missing generated file: {fname}"
        assert fpath.stat().st_size > 0, f"Empty generated file: {fname}"


def test_all_required_real_world_bugs_injected(pipeline_artifacts: dict[str, Any]) -> None:
    raw_dir: Path = pipeline_artifacts["raw_dir"]
    manifest = json.loads((raw_dir / "ground_truth_manifest.json").read_text(encoding="utf-8"))
    bugs = manifest["injected_bug_counts"]

    assert bugs["exact_duplicate_webhooks"] > 0
    assert bugs["logical_duplicate_webhooks"] > 0
    assert bugs["mixed_timezone_webhooks"] > 0
    assert bugs["partial_refund_orders"] > 0
    assert bugs["over_refund_orders"] > 0
    assert bugs["fx_rounding_tolerance_orders"] > 0
    assert bugs["missing_settlement_orders"] > 0
    assert bugs["orphan_settlement_rows"] > 0
    assert bugs["amount_mismatch_orders"] > 0
    assert bugs["missing_gateway_capture_orders"] > 0


def test_generator_is_deterministic(tmp_path: Path) -> None:
    run1 = generate_dataset(GeneratorConfig(seed=99, num_days=10, orders_per_merchant_day=10, output_dir=tmp_path / "r1"))
    run2 = generate_dataset(GeneratorConfig(seed=99, num_days=10, orders_per_merchant_day=10, output_dir=tmp_path / "r2"))

    assert run1["row_counts"] == run2["row_counts"]
    assert run1["injected_bug_counts"] == run2["injected_bug_counts"]
