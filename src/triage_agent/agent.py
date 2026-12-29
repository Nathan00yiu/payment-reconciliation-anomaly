"""Grounded LLM Root-Cause Triage Agent.

Strictly consumes ONLY flagged reconciliation exceptions (`requires_llm_triage = TRUE`)
and statistical anomaly clusters (`analytics.fct_anomaly_alerts`). Queries read-only
supporting logs and transaction timelines, outputs strict Pydantic `InvestigationTicket`
objects, and deterministically verifies every cited transaction ID against DuckDB.

Supports:
  - `gemini` mode: Google Gemini API (`google-genai` Interactions API, `gemini-helium`)
    with function calling when `GEMINI_API_KEY` is present.
  - `deterministic_local` mode: Offline tool-backed synthesis for reproducible CI/pytest
    execution with zero external API keys required.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Literal

import duckdb
import pandas as pd

from src.triage_agent.schemas import InvestigationTicket, SupportingLogEvidence
from src.triage_agent.tools import TriageToolbox, verify_ticket_citations

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_GEMINI_MODEL = "gemini-helium"


@dataclass
class TriageWorkItem:
    """Bundled flagged incident passed to the triage agent."""

    work_item_id: str
    source_type: Literal["reconciliation_exception", "statistical_anomaly"]
    category: str
    merchant_id: str
    region: str
    date_start: str
    date_end: str
    affected_count: int
    financial_impact_usd: float
    signal_summary: str


def _cluster_contiguous_dates(dates: list[str], max_gap_days: int = 1) -> list[tuple[str, str]]:
    """Group sorted ISO date strings into contiguous multi-day incident windows."""
    if not dates:
        return []
    parsed = sorted({date.fromisoformat(d) for d in dates})
    windows: list[tuple[date, date]] = []
    win_start = parsed[0]
    win_end = parsed[0]
    for dt in parsed[1:]:
        if (dt - win_end) <= timedelta(days=max_gap_days):
            win_end = dt
        else:
            windows.append((win_start, win_end))
            win_start = dt
            win_end = dt
    windows.append((win_start, win_end))
    return [(s.isoformat(), e.isoformat()) for s, e in windows]


def build_triage_work_items(db_path: Path) -> list[TriageWorkItem]:
    """Bundle ONLY flagged exceptions and statistical anomalies into triage work items."""
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        exc_rows = con.execute(
            """
            SELECT
                reconciliation_status,
                merchant_id,
                region,
                MIN(CAST(metric_date AS VARCHAR)) AS date_start,
                MAX(CAST(metric_date AS VARCHAR)) AS date_end,
                COUNT(*) AS affected_count,
                ROUND(SUM(ABS(variance_usd_cents)) / 100.0, 2) AS impact_usd,
                ROUND(SUM(order_gross_usd_cents) / 100.0, 2) AS gross_usd
            FROM analytics.fct_payment_reconciliation
            WHERE requires_llm_triage = TRUE
            GROUP BY reconciliation_status, merchant_id, region
            ORDER BY impact_usd DESC, affected_count DESC
            """
        ).fetchall()

        anom_rows = con.execute(
            """
            SELECT
                anomaly_type,
                merchant_id,
                region,
                metric_date,
                observed_value,
                baseline_value,
                rolling_zscore,
                iforest_score,
                order_count,
                net_unreconciled_usd
            FROM analytics.fct_anomaly_alerts
            ORDER BY merchant_id, anomaly_type, metric_date
            """
        ).fetchall()
    finally:
        con.close()

    work_items: list[TriageWorkItem] = []
    idx = 0

    # 1. Reconciliation exception bundles (already strictly filtered to requires_llm_triage = TRUE)
    covered_discrepancy_merchants: set[str] = set()
    for status, merch, region, d_start, d_end, count, impact_usd, gross_usd in exc_rows:
        idx += 1
        covered_discrepancy_merchants.add(merch)
        effective_impact = float(impact_usd) if float(impact_usd) > 0 else float(gross_usd or 0.0)
        work_items.append(
            TriageWorkItem(
                work_item_id=f"WI-{idx:04d}",
                source_type="reconciliation_exception",
                category=str(status),
                merchant_id=str(merch),
                region=str(region),
                date_start=str(d_start),
                date_end=str(d_end),
                affected_count=int(count),
                financial_impact_usd=round(effective_impact, 2),
                signal_summary=(
                    f"{count} flagged {status} transactions for {merch} ({region}) "
                    f"between {d_start} and {d_end}, total financial impact ${effective_impact:,.2f}."
                ),
            )
        )

    # 2. Statistical anomaly clusters (skip DISCREPANCY_RATE_SPIKE if already triaged via exact exceptions)
    anom_groups: dict[tuple[str, str, str], list[tuple[Any, ...]]] = {}
    for row in anom_rows:
        anom_type, merch, region = str(row[0]), str(row[1]), str(row[2])
        if anom_type == "DISCREPANCY_RATE_SPIKE" and merch in covered_discrepancy_merchants:
            continue
        anom_groups.setdefault((anom_type, merch, region), []).append(row)

    for (anom_type, merch, region), rows in sorted(anom_groups.items()):
        windows = _cluster_contiguous_dates([str(r[3]) for r in rows])
        for w_start, w_end in windows:
            w_rows = [r for r in rows if w_start <= str(r[3]) <= w_end]
            max_z = max(float(r[6]) for r in w_rows)
            avg_obs = sum(float(r[4]) for r in w_rows) / len(w_rows)
            avg_base = sum(float(r[5]) for r in w_rows) / len(w_rows)
            total_orders = sum(int(r[8]) for r in w_rows)
            idx += 1
            work_items.append(
                TriageWorkItem(
                    work_item_id=f"WI-{idx:04d}",
                    source_type="statistical_anomaly",
                    category=anom_type if anom_type != "MULTIVARIATE_OUTLIER" else "DISCREPANCY_RATE_SPIKE",
                    merchant_id=merch,
                    region=region,
                    date_start=w_start,
                    date_end=w_end,
                    affected_count=max(1, total_orders),
                    financial_impact_usd=round(sum(float(r[9]) for r in w_rows), 2),
                    signal_summary=(
                        f"Statistical {anom_type} for {merch} ({region}) across {w_start}..{w_end}: "
                        f"observed avg={avg_obs:.3f} vs baseline={avg_base:.3f} (peak z={max_z:.2f})."
                    ),
                )
            )

    return work_items


CATEGORY_LOG_KEYWORDS: dict[str, str] = {
    "MISSING_SETTLEMENT": "SFTP",
    "ORPHAN_SETTLEMENT": "LEGACY",
    "AMOUNT_MISMATCH": "FEE_SCHEDULE",
    "OVER_REFUND": "REFUND_IDEMPOTENCY",
    "MISSING_GATEWAY_CAPTURE": "CAPTURE_TIMEOUT",
    "REFUND_RATE_SPIKE": "CHECKOUT",
    "SETTLEMENT_DELAY_DRIFT": "CLEARING",
    "DISCREPANCY_RATE_SPIKE": "FEE",
}


class TriageAgent:
    """Investigates flagged payment incidents using read-only tools and emits verified tickets."""

    def __init__(
        self,
        db_path: Path,
        logs_path: Path,
        mode: Literal["auto", "gemini", "deterministic_local"] = "auto",
        model: str = DEFAULT_GEMINI_MODEL,
    ) -> None:
        self.db_path = Path(db_path)
        self.logs_path = Path(logs_path)
        self.toolbox = TriageToolbox(self.db_path, self.logs_path)
        self.model = model
        if mode == "auto":
            self.mode: Literal["gemini", "deterministic_local"] = (
                "gemini" if os.environ.get("GEMINI_API_KEY") else "deterministic_local"
            )
        else:
            self.mode = mode

    def _gather_tool_context(self, item: TriageWorkItem) -> dict[str, Any]:
        """Execute read-only investigative tools for the given flagged incident."""
        if item.source_type == "reconciliation_exception":
            txs = self.toolbox.query_reconciliation_exceptions(
                merchant_id=item.merchant_id,
                reconciliation_status=item.category,
                date_start=item.date_start,
                date_end=item.date_end,
                limit=10,
            )
        else:
            txs = self.toolbox.query_anomaly_transactions(
                merchant_id=item.merchant_id,
                date_start=item.date_start,
                date_end=item.date_end,
                anomaly_type=item.category,
                limit=10,
            )

        keyword = CATEGORY_LOG_KEYWORDS.get(item.category)
        logs = self.toolbox.search_supporting_logs(
            merchant_id=item.merchant_id,
            region=item.region,
            date_start=item.date_start,
            date_end=item.date_end,
            keyword=keyword,
            include_global=False,
        )

        sample_timeline = (
            self.toolbox.get_transaction_timeline(txs[0]["order_id"]) if txs else {}
        )
        return {
            "transactions": txs,
            "supporting_logs": logs,
            "sample_timeline": sample_timeline,
        }

    def _triage_with_gemini(
        self,
        ticket_id: str,
        item: TriageWorkItem,
        context: dict[str, Any],
    ) -> InvestigationTicket:
        """Call Google Gemini Interactions API with strict JSON schema output."""
        from google import genai

        client = genai.Client()
        schema_json = json.dumps(InvestigationTicket.model_json_schema(), indent=2)
        prompt = (
            "You are a senior payments operations investigator. Analyze ONLY the verified "
            "DuckDB transaction records and supporting operational logs below, and output a "
            "single JSON object matching the InvestigationTicket schema.\n\n"
            "STRICT RULES:\n"
            "1. Cite ONLY exact `order_id` values present in `transactions` below. Never invent IDs.\n"
            "2. Cite supporting log IDs from `supporting_logs` when relevant.\n"
            f"3. Set `ticket_id` to \"{ticket_id}\" and `triage_mode` to \"gemini\".\n\n"
            f"INCIDENT SUMMARY:\n{item.signal_summary}\n"
            f"Category: {item.category} | Merchant: {item.merchant_id} | Region: {item.region} | "
            f"Window: {item.date_start} to {item.date_end}\n\n"
            f"VERIFIED TOOL CONTEXT:\n{json.dumps(context, indent=2, default=str)}\n\n"
            f"OUTPUT JSON SCHEMA:\n{schema_json}\n"
            "Return ONLY valid JSON with no markdown fences."
        )

        interaction = client.interactions.create(
            model=self.model,
            input=prompt,
            generation_config={"temperature": 0.1},
        )
        raw_text = (interaction.output_text or "").strip()
        if raw_text.startswith("```"):
            raw_text = raw_text.strip("`").removeprefix("json").strip()

        parsed = json.loads(raw_text)
        parsed["ticket_id"] = ticket_id
        parsed["triage_mode"] = "gemini"
        return InvestigationTicket.model_validate(parsed)

    def _triage_deterministic_local(
        self,
        ticket_id: str,
        item: TriageWorkItem,
        context: dict[str, Any],
    ) -> InvestigationTicket:
        """Synthesize a grounded InvestigationTicket using exact tool outputs."""
        txs = context["transactions"]
        logs = context["supporting_logs"]

        cited_ids = [str(tx["order_id"]) for tx in txs[:8] if tx.get("order_id")]
        evidence = [
            SupportingLogEvidence(
                log_id=str(log["log_id"]),
                timestamp_utc=str(log["timestamp_utc"]),
                service=str(log["service"]),
                event_code=str(log["event_code"]),
                summary=str(log["message"]),
            )
            for log in logs[:3]
        ]

        # Compute accurate financial impact for refund spikes from contributing transactions
        impact_usd = item.financial_impact_usd
        if item.category == "REFUND_RATE_SPIKE" and txs:
            impact_usd = round(
                sum(float(tx.get("gateway_refunded_usd_cents") or 0) for tx in txs) / 100.0, 2
            )

        # Severity heuristic
        if item.category in ("MISSING_SETTLEMENT", "OVER_REFUND", "SETTLEMENT_DELAY_DRIFT") or impact_usd >= 1500:
            severity: Literal["P1", "P2", "P3"] = "P1"
        elif item.category in ("AMOUNT_MISMATCH", "REFUND_RATE_SPIKE", "ORPHAN_SETTLEMENT"):
            severity = "P2"
        else:
            severity = "P3"

        # Grounded root-cause hypothesis and remediation actions
        primary_log = logs[0] if logs else None
        if primary_log:
            hypothesis = (
                f"[{primary_log['event_code']}] Correlated with {primary_log['service']} log "
                f"{primary_log['log_id']} ({primary_log['timestamp_utc']}): {primary_log['message']} "
                f"Confirmed across {len(txs)} sampled flagged transactions (e.g., {', '.join(cited_ids[:3])})."
            )
            confidence = 0.92
        else:
            hypothesis = (
                f"Isolated {item.category} pattern affecting {item.affected_count} transaction(s) "
                f"for {item.merchant_id} ({item.region}) between {item.date_start} and {item.date_end} "
                f"(sampled IDs: {', '.join(cited_ids[:3])}). No matching automated incident log found; "
                "requires manual partner bank/gateway reconciliation check."
            )
            confidence = 0.72

        action_map: dict[str, list[str]] = {
            "MISSING_SETTLEMENT": [
                "Request missing SFTP settlement batch retransmission from acquiring bank.",
                "Verify batch trailer checksum in sftp-bank-ingestor before marking batch complete.",
                "Re-run dbt reconciliation after backfilled CSV lands and confirm zero variance.",
            ],
            "ORPHAN_SETTLEMENT": [
                "Verify manual treasury settlement references (ORD-LEGACY-*) with Finance Ops.",
                "Backfill approved B2B wire references into internal_orders or route to dedicated GL account.",
            ],
            "AMOUNT_MISMATCH": [
                "Open fee/amount dispute with acquiring bank citing exact settlement IDs and net variance.",
                "Audit tariff table sync between bank-settlement-adapter and expected fee schedule.",
            ],
            "OVER_REFUND": [
                "Enforce database-level atomic balance check + idempotency key on refund-api.",
                "Initiate clawback/adjustment review for over-refunded orders with Merchant Ops.",
            ],
            "MISSING_GATEWAY_CAPTURE": [
                "Switch order-service from optimistic PAID status to webhook-confirmed capture state machine.",
                "Reconcile uncaptured orders with customer billing before shipping fulfillment.",
            ],
            "REFUND_RATE_SPIKE": [
                "Correlate spike window against recent merchant checkout deployments or policy changes.",
                "Audit refund reason distribution and monitor 24h post-mitigation refund rate.",
            ],
            "SETTLEMENT_DELAY_DRIFT": [
                "Escalate ISO-20022 clearing backlog with APAC partner banks (MUFG/DBS) for ETA.",
                "Adjust treasury liquidity buffer for APAC payout accounts until lag returns below 48h.",
            ],
            "DISCREPANCY_RATE_SPIKE": [
                "Investigate correlated reconciliation exceptions and partner bank configuration changes.",
            ],
        }

        title = f"[{item.region}/{item.merchant_id}] {item.category.replace('_', ' ').title()} ({item.date_start}..{item.date_end})"

        return InvestigationTicket(
            ticket_id=ticket_id,
            severity=severity,
            category=item.category,  # type: ignore[arg-type]
            merchant_id=item.merchant_id,
            region=item.region,
            date_window=f"{item.date_start} to {item.date_end}",
            title=title,
            root_cause_hypothesis=hypothesis,
            cited_transaction_ids=cited_ids,
            supporting_evidence=evidence,
            financial_impact_usd=round(impact_usd, 2),
            affected_transaction_count=item.affected_count,
            recommended_actions=action_map.get(
                item.category,
                ["Review flagged transactions and escalate to Payments Operations."],
            ),
            confidence=confidence,
            triage_mode="deterministic_local",
        )

    def run(self, output_json: Path | None = None) -> dict[str, Any]:
        """Run end-to-end triage over ONLY flagged discrepancies and anomaly clusters."""
        work_items = build_triage_work_items(self.db_path)
        tickets: list[InvestigationTicket] = []

        for idx, item in enumerate(work_items, start=1):
            ticket_id = f"TKT-{idx:04d}"
            context = self._gather_tool_context(item)
            if not context["transactions"]:
                continue

            if self.mode == "gemini":
                try:
                    ticket = self._triage_with_gemini(ticket_id, item, context)
                except (RuntimeError, ValueError, OSError, json.JSONDecodeError):
                    # Graceful degradation if API quota/network/parsing fails
                    ticket = self._triage_deterministic_local(ticket_id, item, context)
            else:
                ticket = self._triage_deterministic_local(ticket_id, item, context)

            is_valid, invalid_ids = verify_ticket_citations(ticket, self.db_path)
            if not is_valid:
                raise ValueError(
                    f"Citation guardrail failed for {ticket_id}: hallucinated IDs {invalid_ids}"
                )
            ticket.citations_verified = True
            tickets.append(ticket)

        # Persist tickets to DuckDB + JSON
        ticket_dicts = [t.model_dump() for t in tickets]
        out_path = Path(output_json or PROJECT_ROOT / "data" / "processed" / "triage_tickets.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(ticket_dicts, indent=2), encoding="utf-8")

        flat_rows = [
            {
                "ticket_id": t.ticket_id,
                "severity": t.severity,
                "category": t.category,
                "merchant_id": t.merchant_id,
                "region": t.region,
                "date_window": t.date_window,
                "title": t.title,
                "root_cause_hypothesis": t.root_cause_hypothesis,
                "cited_transaction_ids_json": json.dumps(t.cited_transaction_ids),
                "financial_impact_usd": t.financial_impact_usd,
                "affected_transaction_count": t.affected_transaction_count,
                "confidence": t.confidence,
                "triage_mode": t.triage_mode,
                "citations_verified": t.citations_verified,
            }
            for t in tickets
        ]
        con = duckdb.connect(str(self.db_path))
        try:
            df_tickets = pd.DataFrame(flat_rows) if flat_rows else pd.DataFrame(
                columns=[
                    "ticket_id",
                    "severity",
                    "category",
                    "merchant_id",
                    "region",
                    "date_window",
                    "title",
                    "root_cause_hypothesis",
                    "cited_transaction_ids_json",
                    "financial_impact_usd",
                    "affected_transaction_count",
                    "confidence",
                    "triage_mode",
                    "citations_verified",
                ]
            )
            con.register("triage_tickets_view", df_tickets)
            con.execute(
                "CREATE OR REPLACE TABLE analytics.fct_triage_tickets AS SELECT * FROM triage_tickets_view;"
            )
            con.unregister("triage_tickets_view")
        finally:
            con.close()

        return {
            "triage_mode": self.mode,
            "work_item_count": len(work_items),
            "ticket_count": len(tickets),
            "all_citations_verified": all(t.citations_verified for t in tickets),
            "total_cited_transactions": sum(len(t.cited_transaction_ids) for t in tickets),
            "tickets": ticket_dicts,
        }


def run_triage(
    db_path: Path | None = None,
    logs_path: Path | None = None,
    output_json: Path | None = None,
    mode: Literal["auto", "gemini", "deterministic_local"] = "auto",
) -> dict[str, Any]:
    """Convenience entry point for running the root-cause triage stage."""
    agent = TriageAgent(
        db_path=Path(db_path or PROJECT_ROOT / "data" / "processed" / "payments.duckdb"),
        logs_path=Path(logs_path or PROJECT_ROOT / "data" / "raw" / "supporting_logs.jsonl"),
        mode=mode,
    )
    return agent.run(output_json=output_json)


if __name__ == "__main__":
    summary = run_triage()
    print(
        f"Generated {summary['ticket_count']} verified investigation tickets "
        f"(mode={summary['triage_mode']}, cited_txs={summary['total_cited_transactions']})"
    )
    for t in summary["tickets"]:
        print(
            f"  {t['ticket_id']} [{t['severity']}] {t['category']} | {t['merchant_id']} | "
            f"impact=${t['financial_impact_usd']:,.2f} | cited={t['cited_transaction_ids'][:3]}"
        )
