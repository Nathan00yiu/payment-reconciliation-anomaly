"""Shared pytest fixtures running an isolated end-to-end pipeline once per session."""

from __future__ import annotations

from typing import Any

import pytest

from src.pipeline import run_pipeline


@pytest.fixture(scope="session")
def pipeline_artifacts(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run the full 4-stage pipeline in an isolated temporary directory."""
    base = tmp_path_factory.mktemp("payment_recon_test")
    raw_dir = base / "raw"
    proc_dir = base / "processed"
    metrics = run_pipeline(
        raw_dir=raw_dir,
        processed_dir=proc_dir,
        seed=42,
        triage_mode="deterministic_local",
    )
    return {
        "raw_dir": raw_dir,
        "processed_dir": proc_dir,
        "db_path": proc_dir / "payments.duckdb",
        "metrics": metrics,
    }
