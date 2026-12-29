"""Read-only DuckDB & log investigative tools and deterministic citation verification."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb

from src.triage_agent.schemas import InvestigationTicket


class TriageToolbox:
    """Read-only investigative toolkit exposed to the LLM triage agent.

    Enforces strict architectural boundaries:
      - Only flagged reconciliation exceptions (`requires_llm_triage = TRUE`) or
        merchant-days inside active statistical anomaly alerts are queried.
      - Never mutates DuckDB tables or raw log files.
    """

    def __init__(self, db_path: Path, logs_path: Path) -> None:
        self.db_path = Path(db_path)
        self.logs_path = Path(logs_path)
        self._logs_cache: list[dict[str, Any]] | None = None

    def _load_logs(self) -> list[dict[str, Any]]:
        if self._logs_cache is None:
            records: list[dict[str, Any]] = []
            if self.logs_path.exists():
                with self.logs_path.open("r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            records.append(json.loads(line))
            self._logs_cache = records
        return self._logs_cache

    def query_reconciliation_exceptions(
        self,
        merchant_id: str | None = None,
        reconciliation_status: str | None = None,
        date_start: str | None = None,
        date_end: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Return ONLY flagged reconciliation discrepancies (`requires_llm_triage = TRUE`)."""
        clauses = ["requires_llm_triage = TRUE"]
        params: list[Any] = []

        if merchant_id:
            clauses.append("merchant_id = ?")
            params.append(merchant_id)
        if reconciliation_status:
            clauses.append("reconciliation_status = ?")
            params.append(reconciliation_status)
        if date_start:
            clauses.append("CAST(metric_date AS VARCHAR) >= ?")
            params.append(date_start)
        if date_end:
            clauses.append("CAST(metric_date AS VARCHAR) <= ?")
            params.append(date_end)

        where_sql = " AND ".join(clauses)
        params.append(int(max(1, min(limit, 50))))

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            rows = con.execute(
                f"""
                SELECT
                    order_id,
                    gateway_tx_id,
                    settlement_id,
                    batch_id,
                    bank_name,
                    merchant_id,
                    region,
                    currency,
                    CAST(metric_date AS VARCHAR) AS metric_date,
                    reconciliation_status,
                    expected_net_usd_cents,
                    bank_settled_net_usd_cents,
                    variance_usd_cents,
                    fee_variance_usd_cents,
                    gateway_refunded_usd_cents,
                    order_gross_usd_cents,
                    settlement_lag_hours
                FROM analytics.fct_payment_reconciliation
                WHERE {where_sql}
                ORDER BY ABS(variance_usd_cents) DESC, order_id ASC
                LIMIT ?
                """,
                params,
            )
            cols = [desc[0] for desc in rows.description]
            return [dict(zip(cols, r)) for r in rows.fetchall()]
        finally:
            con.close()

    def query_anomaly_transactions(
        self,
        merchant_id: str,
        date_start: str,
        date_end: str,
        anomaly_type: str,
        limit: int = 15,
    ) -> list[dict[str, Any]]:
        """Retrieve exact transactions driving a statistical anomaly window."""
        order_clause = "order_gross_usd_cents DESC"
        extra_filter = ""
        if anomaly_type == "REFUND_RATE_SPIKE":
            extra_filter = "AND refund_event_count > 0"
            order_clause = "gateway_refunded_usd_cents DESC, order_id ASC"
        elif anomaly_type == "SETTLEMENT_DELAY_DRIFT":
            extra_filter = "AND settlement_lag_hours IS NOT NULL"
            order_clause = "settlement_lag_hours DESC, order_id ASC"
        elif anomaly_type == "DISCREPANCY_RATE_SPIKE":
            extra_filter = "AND requires_llm_triage = TRUE"
            order_clause = "ABS(variance_usd_cents) DESC, order_id ASC"

        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            rows = con.execute(
                f"""
                SELECT
                    order_id,
                    gateway_tx_id,
                    settlement_id,
                    bank_name,
                    merchant_id,
                    region,
                    currency,
                    CAST(metric_date AS VARCHAR) AS metric_date,
                    reconciliation_status,
                    order_gross_usd_cents,
                    gateway_refunded_usd_cents,
                    refund_event_count,
                    variance_usd_cents,
                    settlement_lag_hours
                FROM analytics.fct_payment_reconciliation
                WHERE merchant_id = ?
                  AND CAST(metric_date AS VARCHAR) >= ?
                  AND CAST(metric_date AS VARCHAR) <= ?
                  {extra_filter}
                ORDER BY {order_clause}
                LIMIT ?
                """,
                [merchant_id, date_start, date_end, int(max(1, min(limit, 50)))],
            )
            cols = [desc[0] for desc in rows.description]
            return [dict(zip(cols, r)) for r in rows.fetchall()]
        finally:
            con.close()

    def search_supporting_logs(
        self,
        merchant_id: str | None = None,
        region: str | None = None,
        date_start: str | None = None,
        date_end: str | None = None,
        keyword: str | None = None,
        include_global: bool = False,
    ) -> list[dict[str, Any]]:
        """Search operational supporting logs matching merchant, region, date window, or keyword."""
        from datetime import date, timedelta

        logs = self._load_logs()
        matches: list[dict[str, Any]] = []
        kw = keyword.lower() if keyword else None

        start_bound = (
            (date.fromisoformat(date_start) - timedelta(days=2)).isoformat()
            if date_start
            else None
        )
        end_bound = (
            (date.fromisoformat(date_end) + timedelta(days=2)).isoformat()
            if date_end
            else None
        )

        for rec in logs:
            rec_merch = str(rec.get("merchant_id", ""))
            rec_region = str(rec.get("region", ""))
            rec_date = str(rec.get("timestamp_utc", ""))[:10]

            if not include_global and rec_merch == "ALL":
                continue
            if merchant_id and rec_merch != merchant_id:
                if rec_merch == "ALL" and include_global:
                    pass
                elif merchant_id not in str(rec.get("message", "")):
                    continue
            if region and rec_region not in (region, "ALL"):
                continue
            if start_bound and rec_date < start_bound:
                continue
            if end_bound and rec_date > end_bound:
                continue
            if kw:
                haystack = f"{rec.get('event_code', '')} {rec.get('service', '')} {rec.get('message', '')}".lower()
                if kw not in haystack:
                    continue
            matches.append(rec)

        return matches[:15]

    def get_transaction_timeline(self, order_id: str) -> dict[str, Any]:
        """Return full cross-system trace (order, raw+dedup webhooks, settlement, logs) for an order."""
        con = duckdb.connect(str(self.db_path), read_only=True)
        try:
            rec_cur = con.execute(
                """
                SELECT
                    order_id, gateway_tx_id, settlement_id, batch_id, bank_name,
                    merchant_id, region, currency, CAST(metric_date AS VARCHAR) AS metric_date,
                    reconciliation_status, expected_net_usd_cents, bank_settled_net_usd_cents,
                    variance_usd_cents, fee_variance_usd_cents, settlement_lag_hours
                FROM analytics.fct_payment_reconciliation
                WHERE order_id = ?
                """,
                [order_id],
            )
            rec_cols = [d[0] for d in rec_cur.description]
            rec_row = rec_cur.fetchone()

            wh_cur = con.execute(
                """
                SELECT
                    event_id, event_type, raw_created_at, CAST(event_ts_utc AS VARCHAR) AS event_ts_utc,
                    delivery_attempt, amount_usd_cents, fee_usd_cents, refund_seq, reason, dedup_status
                FROM analytics.stg_gateway_webhooks_raw
                WHERE order_id = ?
                ORDER BY event_ts_utc ASC
                """,
                [order_id],
            )
            wh_cols = [d[0] for d in wh_cur.description]
            webhooks = [dict(zip(wh_cols, r)) for r in wh_cur.fetchall()]
        finally:
            con.close()

        related_logs = [
            log for log in self._load_logs() if log.get("order_id") == order_id
        ]

        return {
            "order_id": order_id,
            "reconciliation": dict(zip(rec_cols, rec_row)) if rec_row else None,
            "webhooks": webhooks,
            "order_logs": related_logs,
        }


def verify_ticket_citations(
    ticket: InvestigationTicket,
    db_path: Path,
) -> tuple[bool, list[str]]:
    """Verify every cited transaction ID exists in DuckDB within the flagged incident scope.

    Returns (is_valid, invalid_ids). Prevents hallucinated IDs from reaching ops teams.
    """
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        reconciliation_categories = {
            "MISSING_SETTLEMENT",
            "ORPHAN_SETTLEMENT",
            "AMOUNT_MISMATCH",
            "OVER_REFUND",
            "MISSING_GATEWAY_CAPTURE",
        }
        invalid_ids: list[str] = []

        for tx_id in ticket.cited_transaction_ids:
            if ticket.category in reconciliation_categories:
                found = con.execute(
                    """
                    SELECT COUNT(*)
                    FROM analytics.fct_payment_reconciliation
                    WHERE requires_llm_triage = TRUE
                      AND (order_id = ? OR gateway_tx_id = ? OR settlement_id = ?)
                    """,
                    [tx_id, tx_id, tx_id],
                ).fetchone()[0]
            else:
                # Statistical anomaly ticket: ID must exist for that merchant in DuckDB
                found = con.execute(
                    """
                    SELECT COUNT(*)
                    FROM analytics.fct_payment_reconciliation
                    WHERE merchant_id = ?
                      AND (order_id = ? OR gateway_tx_id = ? OR settlement_id = ?)
                    """,
                    [ticket.merchant_id, tx_id, tx_id, tx_id],
                ).fetchone()[0]

            if found == 0:
                invalid_ids.append(tx_id)
    finally:
        con.close()

    return (len(invalid_ids) == 0, invalid_ids)
