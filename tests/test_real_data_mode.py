"""Tests for running the pipeline on external/real data (--skip-generate & Stripe adapter)."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from src.ingestion.adapters import adapt_stripe_exports
from src.pipeline import run_pipeline


def test_skip_generate_fails_clearly_when_inputs_missing(tmp_path: Path) -> None:
    empty_raw = tmp_path / "empty_raw"
    empty_raw.mkdir()
    with pytest.raises(FileNotFoundError, match="internal_orders.csv"):
        run_pipeline(
            raw_dir=empty_raw,
            processed_dir=tmp_path / "out",
            skip_generate=True,
            triage_mode="deterministic_local",
        )


def test_stripe_adapter_and_real_data_pipeline_end_to_end(tmp_path: Path) -> None:
    """Verify real Stripe-format exports adapt cleanly and run with --skip-generate (no ground-truth manifest)."""
    src_dir = tmp_path / "stripe_exports"
    src_dir.mkdir()

    # 1. Sample internal orders CSV (3 orders: 1 matched, 1 missing settlement, 1 fee mismatch)
    orders_csv = src_dir / "orders.csv"
    with orders_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["order_id", "customer_id", "currency", "gross_amount", "expected_fee", "created_at_utc"],
        )
        writer.writeheader()
        writer.writerows(
            [
                {
                    "order_id": "ORD-REAL-001",
                    "customer_id": "CUST-1",
                    "currency": "USD",
                    "gross_amount": "100.00",
                    "expected_fee": "3.20",
                    "created_at_utc": "2026-03-10T10:00:00Z",
                },
                {
                    "order_id": "ORD-REAL-002",
                    "customer_id": "CUST-2",
                    "currency": "USD",
                    "gross_amount": "50.00",
                    "expected_fee": "1.75",
                    "created_at_utc": "2026-03-10T11:00:00Z",
                },
                {
                    "order_id": "ORD-REAL-003",
                    "customer_id": "CUST-3",
                    "currency": "USD",
                    "gross_amount": "200.00",
                    "expected_fee": "6.10",
                    "created_at_utc": "2026-03-10T12:00:00Z",
                },
            ]
        )

    # 2. Sample Stripe Events JSONL (including a duplicate webhook delivery!)
    events_jsonl = src_dir / "stripe_events.jsonl"
    stripe_events = [
        {
            "id": "evt_001",
            "type": "charge.succeeded",
            "created": "2026-03-10T10:01:00Z",
            "data": {
                "object": {
                    "id": "ch_001",
                    "amount": 10000,
                    "currency": "usd",
                    "fee": 320,
                    "metadata": {"order_id": "ORD-REAL-001"},
                }
            },
        },
        # Exact duplicate delivery of evt_001
        {
            "id": "evt_001",
            "type": "charge.succeeded",
            "created": "2026-03-10T10:01:25Z",
            "delivery_attempt": 2,
            "data": {
                "object": {
                    "id": "ch_001",
                    "amount": 10000,
                    "currency": "usd",
                    "fee": 320,
                    "metadata": {"order_id": "ORD-REAL-001"},
                }
            },
        },
        {
            "id": "evt_002",
            "type": "charge.succeeded",
            "created": "2026-03-10T11:01:00Z",
            "data": {
                "object": {
                    "id": "ch_002",
                    "amount": 5000,
                    "currency": "usd",
                    "fee": 175,
                    "metadata": {"order_id": "ORD-REAL-002"},
                }
            },
        },
        {
            "id": "evt_003",
            "type": "charge.succeeded",
            "created": "2026-03-10T12:01:00Z",
            "data": {
                "object": {
                    "id": "ch_003",
                    "amount": 20000,
                    "currency": "usd",
                    "fee": 610,
                    "metadata": {"order_id": "ORD-REAL-003"},
                }
            },
        },
    ]
    events_jsonl.write_text("\n".join(json.dumps(e) for e in stripe_events) + "\n", encoding="utf-8")

    # 3. Sample Stripe Balance Transactions CSV (ORD-REAL-002 missing; ORD-REAL-003 overcharged fee)
    balance_csv = src_dir / "stripe_balance.csv"
    with balance_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "id",
                "Type",
                "Source",
                "Amount",
                "Fee",
                "Net",
                "Currency",
                "Available On (UTC)",
                "metadata[order_id]",
            ],
        )
        writer.writeheader()
        writer.writerows(
            [
                {
                    "id": "txn_001",
                    "Type": "charge",
                    "Source": "ch_001",
                    "Amount": "100.00",
                    "Fee": "3.20",
                    "Net": "96.80",
                    "Currency": "usd",
                    "Available On (UTC)": "2026-03-12 08:00:00",
                    "metadata[order_id]": "ORD-REAL-001",
                },
                {
                    "id": "txn_003",
                    "Type": "charge",
                    "Source": "ch_003",
                    "Amount": "200.00",
                    "Fee": "8.60",  # $2.50 fee overcharge!
                    "Net": "191.40",
                    "Currency": "usd",
                    "Available On (UTC)": "2026-03-12 09:00:00",
                    "metadata[order_id]": "ORD-REAL-003",
                },
            ]
        )

    adapted_dir = tmp_path / "adapted_raw"
    counts = adapt_stripe_exports(
        orders_csv=orders_csv,
        stripe_events_jsonl=events_jsonl,
        stripe_balance_csv=balance_csv,
        output_dir=adapted_dir,
    )
    assert counts == {"internal_orders": 3, "gateway_webhooks": 4, "bank_settlements": 2}

    # Run Stages 2-4 with --skip-generate and NO ground_truth_manifest.json or supporting_logs.jsonl
    metrics = run_pipeline(
        raw_dir=adapted_dir,
        processed_dir=tmp_path / "processed",
        skip_generate=True,
        triage_mode="deterministic_local",
    )

    assert metrics["mode"] == "real_data"
    assert metrics["reconciliation"]["dbt_passed"] is True
    assert metrics["reconciliation"]["duplicates_suppressed"]["EXACT_EVENT_ID_DUPLICATE"] == 1
    assert metrics["reconciliation"]["status_breakdown"]["MATCHED"]["count"] == 1
    assert metrics["reconciliation"]["status_breakdown"]["MISSING_SETTLEMENT"]["count"] == 1
    assert metrics["reconciliation"]["status_breakdown"]["AMOUNT_MISMATCH"]["count"] == 1
    assert metrics["anomaly_detection"]["evaluation"] is None
    assert metrics["triage_agent"]["ticket_count"] == 2
    assert metrics["triage_agent"]["all_citations_verified"] is True
