"""Tests & smoke eval for Milestone 4: Grounded LLM triage agent and citation guardrails."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.triage_agent.schemas import InvestigationTicket
from src.triage_agent.tools import TriageToolbox, verify_ticket_citations


def test_toolbox_never_leaks_matched_rows(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    logs_path: Path = pipeline_artifacts["raw_dir"] / "supporting_logs.jsonl"
    toolbox = TriageToolbox(db_path=db_path, logs_path=logs_path)

    rows = toolbox.query_reconciliation_exceptions(limit=50)
    assert len(rows) > 0
    for row in rows:
        assert row["reconciliation_status"] not in ("MATCHED", "MATCHED_WITH_ROUNDING_TOLERANCE")


def test_all_emitted_tickets_valid_and_citations_verified(pipeline_artifacts: dict[str, Any]) -> None:
    proc_dir: Path = pipeline_artifacts["processed_dir"]
    db_path: Path = pipeline_artifacts["db_path"]
    triage_metrics = pipeline_artifacts["metrics"]["triage_agent"]

    assert triage_metrics["ticket_count"] >= 6
    assert triage_metrics["all_citations_verified"] is True
    assert triage_metrics["llm_call_reduction_pct"] >= 99.0

    raw_tickets = json.loads((proc_dir / "triage_tickets.json").read_text(encoding="utf-8"))
    for raw in raw_tickets:
        ticket = InvestigationTicket.model_validate(raw)
        is_valid, invalid_ids = verify_ticket_citations(ticket, db_path)
        assert is_valid, f"Ticket {ticket.ticket_id} cited invalid IDs: {invalid_ids}"
        assert len(ticket.cited_transaction_ids) >= 1


def test_citation_guardrail_rejects_hallucinated_ids(pipeline_artifacts: dict[str, Any]) -> None:
    db_path: Path = pipeline_artifacts["db_path"]
    fake_ticket = InvestigationTicket(
        ticket_id="TKT-9999",
        severity="P1",
        category="MISSING_SETTLEMENT",
        merchant_id="MERCH_001",
        region="US",
        date_window="2026-02-12 to 2026-02-12",
        title="Hallucination Guardrail Test",
        root_cause_hypothesis="Synthetic test verifying hallucinated IDs are rejected by DuckDB.",
        cited_transaction_ids=["ORD-9999999"],
        supporting_evidence=[],
        financial_impact_usd=100.0,
        affected_transaction_count=1,
        recommended_actions=["Reject hallucinated citation."],
        confidence=0.5,
        triage_mode="deterministic_local",
    )

    is_valid, invalid_ids = verify_ticket_citations(fake_ticket, db_path)
    assert is_valid is False
    assert invalid_ids == ["ORD-9999999"]


def test_smoke_eval_root_cause_log_grounding(pipeline_artifacts: dict[str, Any]) -> None:
    """Smoke eval: major injected incidents must cite their true operational root-cause logs."""
    proc_dir: Path = pipeline_artifacts["processed_dir"]
    tickets = json.loads((proc_dir / "triage_tickets.json").read_text(encoding="utf-8"))

    cited_codes_by_category: dict[str, set[str]] = {}
    for t in tickets:
        cat = t["category"]
        codes = {ev["event_code"] for ev in t["supporting_evidence"]}
        cited_codes_by_category.setdefault(cat, set()).update(codes)

    assert "SFTP_BATCH_TRUNCATED" in cited_codes_by_category.get("MISSING_SETTLEMENT", set())
    assert "FEE_SCHEDULE_MISMATCH" in cited_codes_by_category.get("AMOUNT_MISMATCH", set())
    assert "CHECKOUT_RELEASE_REGRESSION" in cited_codes_by_category.get("REFUND_RATE_SPIKE", set())
    assert "APAC_CLEARING_BACKLOG" in cited_codes_by_category.get("SETTLEMENT_DELAY_DRIFT", set())
    assert "REFUND_IDEMPOTENCY_RACE" in cited_codes_by_category.get("OVER_REFUND", set())
    assert "LEGACY_MANUAL_SETTLEMENT" in cited_codes_by_category.get("ORPHAN_SETTLEMENT", set())
