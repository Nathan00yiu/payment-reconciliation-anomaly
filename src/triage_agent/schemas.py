"""Pydantic schemas for grounded LLM root-cause triage tickets."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator


class SupportingLogEvidence(BaseModel):
    """Corroborating operational log entry retrieved by investigative tools."""

    log_id: str = Field(..., min_length=1)
    timestamp_utc: str = Field(..., min_length=1)
    service: str = Field(..., min_length=1)
    event_code: str = Field(..., min_length=1)
    summary: str = Field(..., min_length=1)


class InvestigationTicket(BaseModel):
    """Structured root-cause investigation ticket emitted by the triage agent."""

    ticket_id: str = Field(..., pattern=r"^TKT-\d{4}$")
    severity: Literal["P1", "P2", "P3"]
    category: Literal[
        "MISSING_SETTLEMENT",
        "ORPHAN_SETTLEMENT",
        "AMOUNT_MISMATCH",
        "OVER_REFUND",
        "MISSING_GATEWAY_CAPTURE",
        "REFUND_RATE_SPIKE",
        "SETTLEMENT_DELAY_DRIFT",
        "DISCREPANCY_RATE_SPIKE",
    ]
    merchant_id: str = Field(..., min_length=1)
    region: str = Field(..., min_length=1)
    date_window: str = Field(..., min_length=1)
    title: str = Field(..., min_length=5)
    root_cause_hypothesis: str = Field(..., min_length=10)
    cited_transaction_ids: list[str] = Field(..., min_length=1)
    supporting_evidence: list[SupportingLogEvidence] = Field(default_factory=list)
    financial_impact_usd: float = Field(..., ge=0.0)
    affected_transaction_count: int = Field(..., ge=1)
    recommended_actions: list[str] = Field(..., min_length=1)
    confidence: float = Field(..., ge=0.0, le=1.0)
    triage_mode: Literal["gemini", "deterministic_local"]
    citations_verified: bool = False

    @field_validator("cited_transaction_ids")
    @classmethod
    def _validate_unique_nonempty_ids(cls, value: list[str]) -> list[str]:
        cleaned = [item.strip() for item in value if item and item.strip()]
        if not cleaned:
            raise ValueError("cited_transaction_ids must contain at least one exact transaction ID")
        # Preserve order while deduplicating
        return list(dict.fromkeys(cleaned))
