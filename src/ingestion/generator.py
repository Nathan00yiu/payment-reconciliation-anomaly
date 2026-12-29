"""Realistic multi-source payment data generator with injected enterprise bugs.

Generates three raw enterprise sources plus operational supporting logs:
  1. internal_orders.csv       - Internal order ledger (UTC)
  2. gateway_webhooks.jsonl    - Payment gateway webhook stream (mixed ISO-8601 offsets, duplicates, partial refunds)
  3. bank_settlements.csv      - Daily bank settlement batches (bank-local timestamps, FX rounding, missing/orphan rows)
  4. supporting_logs.jsonl     - Operational & incident logs queried by the LLM triage agent
  5. ground_truth_manifest.json - Exact catalog of injected bugs & statistical anomalies for evaluation
"""

from __future__ import annotations

import csv
import json
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

from src.ingestion.config import (
    BASE_FX_TO_USD,
    CURRENCY_MINOR_FACTOR,
    DEFAULT_MERCHANTS,
    GeneratorConfig,
)

WEBHOOK_OFFSETS: tuple[timezone, ...] = (
    UTC,
    timezone(timedelta(hours=8)),
    timezone(timedelta(hours=-5)),
    timezone(timedelta(hours=1)),
    timezone(timedelta(hours=9)),
    timezone(timedelta(hours=-8)),
)


def _format_local_wall_clock(dt_utc: datetime, tz_name: str) -> tuple[str, str]:
    """Convert UTC datetime to bank-local naive timestamp and local date string."""
    local_dt = dt_utc.astimezone(ZoneInfo(tz_name))
    return local_dt.strftime("%Y-%m-%d %H:%M:%S"), local_dt.strftime("%Y-%m-%d")


def _compute_usd_cents(amount_minor: int, currency: str, fx_rate: float) -> int:
    """Convert minor units in source currency to USD cents."""
    factor = CURRENCY_MINOR_FACTOR[currency]
    amount_major = amount_minor / factor
    return round(amount_major * fx_rate * 100)


def generate_dataset(config: GeneratorConfig | None = None) -> dict[str, Any]:
    """Generate all raw payment datasets and return generation summary metadata."""
    cfg = config or GeneratorConfig()
    rng = np.random.default_rng(cfg.seed)
    out_dir = Path(cfg.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    start_dt = date.fromisoformat(cfg.start_date)

    # Generate daily FX rates with slight realistic drift
    daily_fx: dict[tuple[int, str], float] = {}
    current_fx = dict(BASE_FX_TO_USD)
    for day_idx in range(cfg.num_days):
        for ccy, base in BASE_FX_TO_USD.items():
            if ccy == "USD":
                daily_fx[(day_idx, ccy)] = 1.0
            else:
                drift = float(rng.normal(0.0, base * 0.0025))
                current_fx[ccy] = max(base * 0.92, min(base * 1.08, current_fx[ccy] + drift))
                daily_fx[(day_idx, ccy)] = round(current_fx[ccy], 6)

    # Define ground-truth anomaly windows (0-indexed day offsets from start_date)
    # Days 0..59 -> plenty of 14-day baseline history before day 38
    refund_spike_days = set(range(45, 49))  # Days 45-48: MERCH_003 (EU)
    lag_drift_days = set(range(50, 55))  # Days 50-54: MERCH_006 & MERCH_007 (APAC)
    fee_bug_days = set(range(38, 41))  # Days 38-40: MERCH_005 (UK)
    dropped_batch_day = 42  # Day 42: MERCH_001 & MERCH_002 (US) missing settlements

    orders_rows: list[dict[str, Any]] = []
    webhook_events: list[dict[str, Any]] = []
    settlement_rows: list[dict[str, Any]] = []
    ops_logs: list[dict[str, Any]] = []

    bug_counts = {
        "exact_duplicate_webhooks": 0,
        "logical_duplicate_webhooks": 0,
        "mixed_timezone_webhooks": 0,
        "partial_refund_orders": 0,
        "over_refund_orders": 0,
        "fx_rounding_tolerance_orders": 0,
        "missing_settlement_orders": 0,
        "orphan_settlement_rows": 0,
        "amount_mismatch_orders": 0,
        "missing_gateway_capture_orders": 0,
    }

    injected_order_ids: dict[str, list[str]] = {
        "missing_settlement": [],
        "orphan_settlement": [],
        "over_refund": [],
        "amount_mismatch": [],
        "missing_gateway_capture": [],
        "fx_rounding_tolerance": [],
    }

    ground_truth_anomalies: list[dict[str, Any]] = []
    order_counter = 100000
    event_counter = 500000
    settlement_counter = 800000
    log_counter = 1000

    def next_log_id() -> str:
        nonlocal log_counter
        log_counter += 1
        return f"LOG-{log_counter:06d}"

    # Pre-seed scheduled incident operational logs tied to the injected failure windows
    def _d(day_offset: int) -> str:
        return (start_dt + timedelta(days=day_offset)).isoformat()

    ops_logs.extend(
        [
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(38)}T06:15:00Z",
                "service": "bank-settlement-adapter",
                "severity": "ERROR",
                "merchant_id": "MERCH_005",
                "region": "UK",
                "bank_name": "BANK_UK_BARCLAYS",
                "event_code": "FEE_SCHEDULE_MISMATCH",
                "message": (
                    "BANK_UK_BARCLAYS applied legacy cross-border interchange surcharge "
                    "(+250 USD cents / $2.50 flat per tx) to MERCH_005 settlement batches "
                    "following tariff table update v2026.02.08."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(41)}T09:00:00Z",
                "service": "bank-settlement-adapter",
                "severity": "INFO",
                "merchant_id": "MERCH_005",
                "region": "UK",
                "bank_name": "BANK_UK_BARCLAYS",
                "event_code": "FEE_SCHEDULE_RESTORED",
                "message": "BANK_UK_BARCLAYS reverted MERCH_005 interchange tariff table to standard UK domestic tier.",
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(42)}T23:40:12Z",
                "service": "sftp-bank-ingestor",
                "severity": "CRITICAL",
                "merchant_id": "MERCH_001",
                "region": "US",
                "bank_name": "BANK_US_CHASE",
                "event_code": "SFTP_BATCH_TRUNCATED",
                "message": (
                    "SFTP transfer timeout on BANK_US_CHASE settlement file BATCH-20260212-US-02 "
                    "(EOF before trailer record); afternoon capture batch for MERCH_001/MERCH_002 "
                    "was not ingested into bank_settlements.csv."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(45)}T07:32:00Z",
                "service": "merchant-checkout-deploy",
                "severity": "WARN",
                "merchant_id": "MERCH_003",
                "region": "EU",
                "bank_name": "BANK_EU_DEUTSCHE",
                "event_code": "CHECKOUT_RELEASE_REGRESSION",
                "message": (
                    "EuroStyle Retail (MERCH_003) deployed checkout v4.12.0 in EU region. "
                    "VAT + express shipping calculator misquoted totals on EU orders, triggering "
                    "elevated customer refund requests across days 2026-02-15 to 2026-02-18."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(49)}T08:05:00Z",
                "service": "merchant-checkout-deploy",
                "severity": "INFO",
                "merchant_id": "MERCH_003",
                "region": "EU",
                "bank_name": "BANK_EU_DEUTSCHE",
                "event_code": "CHECKOUT_ROLLBACK_COMPLETE",
                "message": "MERCH_003 rolled back EU checkout to v4.11.9; customer refund rate returning to baseline.",
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(50)}T02:10:00Z",
                "service": "clearing-monitor",
                "severity": "ERROR",
                "merchant_id": "MERCH_006",
                "region": "APAC",
                "bank_name": "BANK_APAC_MUFG",
                "event_code": "APAC_CLEARING_BACKLOG",
                "message": (
                    "APAC regional clearing gateway (BANK_APAC_MUFG / BANK_APAC_DBS) hit ISO-20022 "
                    "batch queue backlog after midnight cutoff window shift; settlement latency "
                    "drifted from ~37h baseline to >105h for MERCH_006 and MERCH_007."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(50)}T02:12:30Z",
                "service": "clearing-monitor",
                "severity": "ERROR",
                "merchant_id": "MERCH_007",
                "region": "APAC",
                "bank_name": "BANK_APAC_DBS",
                "event_code": "APAC_CLEARING_BACKLOG",
                "message": (
                    "BANK_APAC_DBS settlement clearing queue delayed by 72+ hours due to regional "
                    "APAC clearing rail maintenance and ISO-20022 schema migration."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(20)}T14:22:00Z",
                "service": "refund-api",
                "severity": "ERROR",
                "merchant_id": "MERCH_004",
                "region": "EU",
                "bank_name": "BANK_EU_DEUTSCHE",
                "event_code": "REFUND_IDEMPOTENCY_RACE",
                "message": (
                    "Concurrent partial refund requests bypassed optimistic locking on MERCH_004 "
                    "refund endpoint, allowing cumulative refunds to exceed original capture amount."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(15)}T11:00:00Z",
                "service": "treasury-ops",
                "severity": "WARN",
                "merchant_id": "MERCH_001",
                "region": "US",
                "bank_name": "BANK_US_CHASE",
                "event_code": "LEGACY_MANUAL_SETTLEMENT",
                "message": (
                    "Treasury operations posted manual B2B enterprise invoice settlements directly "
                    "to BANK_US_CHASE using ORD-LEGACY-* references absent from internal_orders."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(10)}T04:00:00Z",
                "service": "fx-reconciler",
                "severity": "INFO",
                "merchant_id": "ALL",
                "region": "ALL",
                "bank_name": "ALL",
                "event_code": "FX_ROUNDING_POLICY",
                "message": (
                    "Gateway computes FX at 4-decimal precision while partner banks truncate to "
                    "2-decimal minor units; +/- 2 USD cents variance on EUR/GBP/JPY orders is expected."
                ),
            },
            {
                "log_id": next_log_id(),
                "timestamp_utc": f"{_d(25)}T19:15:44Z",
                "service": "webhook-ingestor",
                "severity": "WARN",
                "merchant_id": "ALL",
                "region": "ALL",
                "bank_name": "ALL",
                "event_code": "WEBHOOK_RETRY_STORM",
                "message": (
                    "Gateway webhook consumer experienced transient 504 timeouts, causing Stripe-sim "
                    "to emit exact event_id retries and logical duplicate capture webhooks."
                ),
            },
        ]
    )

    # Track injected anomaly windows in ground truth manifest
    for day_idx in sorted(refund_spike_days):
        ground_truth_anomalies.append(
            {
                "metric_date": _d(day_idx),
                "merchant_id": "MERCH_003",
                "region": "EU",
                "anomaly_type": "REFUND_RATE_SPIKE",
                "root_cause_code": "CHECKOUT_RELEASE_REGRESSION",
            }
        )
    for day_idx in sorted(lag_drift_days):
        for merch_id in ("MERCH_006", "MERCH_007"):
            ground_truth_anomalies.append(
                {
                    "metric_date": _d(day_idx),
                    "merchant_id": merch_id,
                    "region": "APAC",
                    "anomaly_type": "SETTLEMENT_DELAY_DRIFT",
                    "root_cause_code": "APAC_CLEARING_BACKLOG",
                }
            )
    for day_idx in sorted(fee_bug_days):
        ground_truth_anomalies.append(
            {
                "metric_date": _d(day_idx),
                "merchant_id": "MERCH_005",
                "region": "UK",
                "anomaly_type": "DISCREPANCY_RATE_SPIKE",
                "root_cause_code": "FEE_SCHEDULE_MISMATCH",
            }
        )
    for merch_id in ("MERCH_001", "MERCH_002"):
        ground_truth_anomalies.append(
            {
                "metric_date": _d(dropped_batch_day),
                "merchant_id": merch_id,
                "region": "US",
                "anomaly_type": "DISCREPANCY_RATE_SPIKE",
                "root_cause_code": "SFTP_BATCH_TRUNCATED",
            }
        )

    over_refund_remaining = 5
    missing_capture_remaining = 4
    scattered_missing_settlement_remaining = 6
    scattered_amount_mismatch_remaining = 5

    for day_idx in range(cfg.num_days):
        current_day = start_dt + timedelta(days=day_idx)
        for merchant in DEFAULT_MERCHANTS:
            # Slight natural volume variation per merchant-day
            n_orders = int(max(18, rng.poisson(cfg.orders_per_merchant_day)))
            fx_rate = daily_fx[(day_idx, merchant.currency)]

            # Effective refund rate for this merchant-day
            refund_prob = merchant.base_refund_rate
            if merchant.merchant_id == "MERCH_003" and day_idx in refund_spike_days:
                refund_prob = 0.28  # Clear, sustained spike from 3% -> 28%

            # Effective settlement lag hours
            base_lag_hours = merchant.base_settlement_lag_hours
            if merchant.merchant_id in ("MERCH_006", "MERCH_007") and day_idx in lag_drift_days:
                base_lag_hours = 112.0  # Drift from ~37h -> ~112h (~4.7 days)

            for idx_in_day in range(n_orders):
                order_counter += 1
                order_id = f"ORD-{order_counter:07d}"
                gateway_tx_id = f"GTX-{order_counter:07d}"
                customer_id = f"CUST-{int(rng.integers(10000, 99999))}"

                # Spread timestamps across the entire UTC day (including midnight boundaries!)
                seconds_in_day = int(rng.integers(0, 86400))
                order_ts_utc = datetime(
                    current_day.year,
                    current_day.month,
                    current_day.day,
                    tzinfo=UTC,
                ) + timedelta(seconds=seconds_in_day)

                # Generate realistic log-normal order amount in USD cents, convert to source currency
                raw_usd = float(
                    rng.lognormal(
                        mean=np.log(merchant.avg_order_usd_cents),
                        sigma=0.45,
                    )
                )
                target_usd_cents = int(max(1500, min(150000, round(raw_usd))))
                factor = CURRENCY_MINOR_FACTOR[merchant.currency]
                gross_amount_minor = int(max(100, round((target_usd_cents / 100.0) / fx_rate * factor)))
                expected_usd_cents = _compute_usd_cents(gross_amount_minor, merchant.currency, fx_rate)
                expected_fee_usd_cents = int(
                    round(expected_usd_cents * merchant.fee_pct) + merchant.fixed_fee_usd_cents
                )
                expected_net_usd_cents = expected_usd_cents - expected_fee_usd_cents

                orders_rows.append(
                    {
                        "order_id": order_id,
                        "merchant_id": merchant.merchant_id,
                        "customer_id": customer_id,
                        "region": merchant.region,
                        "currency": merchant.currency,
                        "gross_amount_minor": gross_amount_minor,
                        "expected_fx_rate": f"{fx_rate:.6f}",
                        "expected_usd_cents": expected_usd_cents,
                        "expected_fee_usd_cents": expected_fee_usd_cents,
                        "expected_net_usd_cents": expected_net_usd_cents,
                        "order_status": "PAID",
                        "created_at_utc": order_ts_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    }
                )

                # Inject rare MISSING_GATEWAY_CAPTURE bug (internal order PAID, no gateway webhook/bank)
                if (
                    missing_capture_remaining > 0
                    and merchant.merchant_id == "MERCH_008"
                    and day_idx in (18, 26, 33, 47)
                    and idx_in_day == 2
                ):
                    missing_capture_remaining -= 1
                    bug_counts["missing_gateway_capture_orders"] += 1
                    injected_order_ids["missing_gateway_capture"].append(order_id)
                    ops_logs.append(
                        {
                            "log_id": next_log_id(),
                            "timestamp_utc": (order_ts_utc + timedelta(seconds=12)).strftime(
                                "%Y-%m-%dT%H:%M:%SZ"
                            ),
                            "service": "order-service",
                            "severity": "ERROR",
                            "merchant_id": merchant.merchant_id,
                            "region": merchant.region,
                            "bank_name": merchant.bank_name,
                            "event_code": "GATEWAY_CAPTURE_TIMEOUT",
                            "order_id": order_id,
                            "message": (
                                f"Order {order_id} marked PAID optimistically before gateway capture "
                                "confirmation; gateway timed out with 502 and never captured funds."
                            ),
                        }
                    )
                    continue

                # Emit payment.captured webhook with mixed timezone offset
                capture_ts_utc = order_ts_utc + timedelta(seconds=int(rng.integers(5, 180)))
                wh_tz = WEBHOOK_OFFSETS[int(rng.integers(0, len(WEBHOOK_OFFSETS)))]
                if wh_tz != UTC:
                    bug_counts["mixed_timezone_webhooks"] += 1

                event_counter += 1
                capture_event_id = f"EVT-{event_counter:07d}"
                capture_event = {
                    "event_id": capture_event_id,
                    "event_type": "payment.captured",
                    "created_at": capture_ts_utc.astimezone(wh_tz).isoformat(),
                    "delivery_attempt": 1,
                    "gateway": "stripe_sim",
                    "payload": {
                        "gateway_tx_id": gateway_tx_id,
                        "order_id": order_id,
                        "merchant_id": merchant.merchant_id,
                        "region": merchant.region,
                        "currency": merchant.currency,
                        "amount_minor": gross_amount_minor,
                        "fx_rate": fx_rate,
                        "amount_usd_cents": expected_usd_cents,
                        "fee_usd_cents": expected_fee_usd_cents,
                        "refund_seq": 0,
                        "reason": "capture_succeeded",
                    },
                }
                webhook_events.append(capture_event)

                # Bug 1a: Exact duplicate webhook (same event_id, delivery_attempt=2)
                if float(rng.random()) < cfg.exact_duplicate_webhook_rate:
                    bug_counts["exact_duplicate_webhooks"] += 1
                    dup_ev = json.loads(json.dumps(capture_event))
                    dup_ev["delivery_attempt"] = 2
                    dup_ev["created_at"] = (
                        (capture_ts_utc + timedelta(seconds=int(rng.integers(3, 45))))
                        .astimezone(wh_tz)
                        .isoformat()
                    )
                    webhook_events.append(dup_ev)

                # Bug 1b: Logical duplicate webhook (different event_id, same order_id/capture)
                if float(rng.random()) < cfg.logical_duplicate_webhook_rate:
                    bug_counts["logical_duplicate_webhooks"] += 1
                    event_counter += 1
                    ldup_ev = json.loads(json.dumps(capture_event))
                    ldup_ev["event_id"] = f"EVT-{event_counter:07d}"
                    ldup_ev["delivery_attempt"] = 1
                    ldup_ev["created_at"] = (
                        (capture_ts_utc + timedelta(seconds=int(rng.integers(10, 90))))
                        .astimezone(wh_tz)
                        .isoformat()
                    )
                    webhook_events.append(ldup_ev)

                # Decide refund(s)
                total_refund_usd_cents = 0
                is_over_refund = (
                    over_refund_remaining > 0
                    and merchant.merchant_id == "MERCH_004"
                    and day_idx in (20, 21, 22, 23, 24)
                    and idx_in_day == 3
                )
                is_refunded = is_over_refund or (float(rng.random()) < refund_prob)

                if is_refunded:
                    if is_over_refund:
                        over_refund_remaining -= 1
                        bug_counts["over_refund_orders"] += 1
                        injected_order_ids["over_refund"].append(order_id)
                        # Two partial refunds summing to ~125% of gross amount!
                        part1_usd = round(expected_usd_cents * 0.65)
                        part2_usd = round(expected_usd_cents * 0.60)
                        refund_parts_usd = [part1_usd, part2_usd]
                        refund_reason = "duplicate_partial_refund_race"
                    elif float(rng.random()) < cfg.partial_refund_split_rate:
                        # Legitimate multi-part partial refund (2 chunks <= gross)
                        bug_counts["partial_refund_orders"] += 1
                        p1 = round(expected_usd_cents * float(rng.uniform(0.20, 0.45)))
                        p2 = round(expected_usd_cents * float(rng.uniform(0.15, 0.40)))
                        if p1 + p2 > expected_usd_cents:
                            p2 = max(100, expected_usd_cents - p1)
                        refund_parts_usd = [p1, p2]
                        refund_reason = (
                            "checkout_vat_misquote"
                            if (merchant.merchant_id == "MERCH_003" and day_idx in refund_spike_days)
                            else "partial_return"
                        )
                    else:
                        refund_parts_usd = [expected_usd_cents]
                        refund_reason = (
                            "checkout_vat_misquote"
                            if (merchant.merchant_id == "MERCH_003" and day_idx in refund_spike_days)
                            else "customer_requested"
                        )

                    for seq_idx, ref_usd in enumerate(refund_parts_usd, start=1):
                        total_refund_usd_cents += ref_usd
                        ref_minor = int(max(1, round((ref_usd / 100.0) / fx_rate * factor)))
                        ref_ts_utc = capture_ts_utc + timedelta(
                            hours=float(rng.uniform(2.0, 20.0)) + seq_idx * 1.5
                        )
                        ref_tz = WEBHOOK_OFFSETS[int(rng.integers(0, len(WEBHOOK_OFFSETS)))]
                        event_counter += 1
                        ref_event = {
                            "event_id": f"EVT-{event_counter:07d}",
                            "event_type": "refund.succeeded",
                            "created_at": ref_ts_utc.astimezone(ref_tz).isoformat(),
                            "delivery_attempt": 1,
                            "gateway": "stripe_sim",
                            "payload": {
                                "gateway_tx_id": gateway_tx_id,
                                "order_id": order_id,
                                "merchant_id": merchant.merchant_id,
                                "region": merchant.region,
                                "currency": merchant.currency,
                                "amount_minor": ref_minor,
                                "fx_rate": fx_rate,
                                "amount_usd_cents": ref_usd,
                                "fee_usd_cents": 0,
                                "refund_seq": seq_idx,
                                "reason": refund_reason,
                            },
                        }
                        webhook_events.append(ref_event)

                        # Occasionally duplicate a refund webhook too (exact duplicate)
                        if float(rng.random()) < cfg.exact_duplicate_webhook_rate:
                            bug_counts["exact_duplicate_webhooks"] += 1
                            dup_ref = json.loads(json.dumps(ref_event))
                            dup_ref["delivery_attempt"] = 2
                            webhook_events.append(dup_ref)

                # Decide whether bank settlement is missing!
                is_dropped_batch = (
                    day_idx == dropped_batch_day
                    and merchant.merchant_id in ("MERCH_001", "MERCH_002")
                    and idx_in_day < 9  # 18 orders total (9 per merchant)
                )
                is_scattered_missing = (
                    not is_dropped_batch
                    and scattered_missing_settlement_remaining > 0
                    and merchant.merchant_id == "MERCH_003"
                    and day_idx in (12, 19, 27, 31, 36, 51)
                    and idx_in_day == 5
                )
                if is_dropped_batch or is_scattered_missing:
                    if is_scattered_missing:
                        scattered_missing_settlement_remaining -= 1
                    bug_counts["missing_settlement_orders"] += 1
                    injected_order_ids["missing_settlement"].append(order_id)
                    continue

                # Compute bank settlement row
                lag_hours = max(6.0, float(rng.normal(base_lag_hours, 4.5)))
                settled_ts_utc = capture_ts_utc + timedelta(hours=lag_hours)
                settled_local_str, settled_date_local = _format_local_wall_clock(
                    settled_ts_utc, merchant.bank_timezone
                )

                settled_gross_usd = expected_usd_cents
                settled_fee_usd = expected_fee_usd_cents
                settled_refund_usd = total_refund_usd_cents
                bank_fx = fx_rate

                # Bug: Currency FX rounding noise (+/- 1 or 2 cents on non-USD orders)
                if (
                    merchant.currency != "USD"
                    and not is_over_refund
                    and float(rng.random()) < cfg.fx_rounding_noise_rate
                ):
                    delta = int(rng.choice([-2, -1, 1, 2]))
                    settled_gross_usd += delta
                    bank_fx = round(fx_rate, 4)
                    bug_counts["fx_rounding_tolerance_orders"] += 1
                    injected_order_ids["fx_rounding_tolerance"].append(order_id)

                # Bug: Fee schedule misconfiguration on MERCH_005 days 38-40 (+250 cents fee)
                is_fee_bug = (
                    merchant.merchant_id == "MERCH_005"
                    and day_idx in fee_bug_days
                    and idx_in_day < 12  # ~36 affected orders across 3 days
                )
                is_scattered_mismatch = (
                    not is_fee_bug
                    and scattered_amount_mismatch_remaining > 0
                    and merchant.merchant_id == "MERCH_002"
                    and day_idx in (14, 22, 29, 35, 44)
                    and idx_in_day == 4
                )
                if is_fee_bug:
                    settled_fee_usd += 250  # $2.50 unexpected interchange surcharge
                    bug_counts["amount_mismatch_orders"] += 1
                    injected_order_ids["amount_mismatch"].append(order_id)
                elif is_scattered_mismatch:
                    scattered_amount_mismatch_remaining -= 1
                    settled_fee_usd += int(rng.choice([175, 320, 450]))
                    bug_counts["amount_mismatch_orders"] += 1
                    injected_order_ids["amount_mismatch"].append(order_id)

                settled_net_usd = settled_gross_usd - settled_fee_usd - settled_refund_usd
                settlement_counter += 1
                batch_id = f"BATCH-{settled_date_local.replace('-', '')}-{merchant.region}-01"
                settlement_rows.append(
                    {
                        "settlement_id": f"SET-{settlement_counter:07d}",
                        "batch_id": batch_id,
                        "bank_name": merchant.bank_name,
                        "bank_timezone": merchant.bank_timezone,
                        "order_id": order_id,
                        "gateway_tx_id": gateway_tx_id,
                        "merchant_id": merchant.merchant_id,
                        "region": merchant.region,
                        "settlement_currency": "USD",
                        "settled_gross_usd_cents": settled_gross_usd,
                        "settled_fee_usd_cents": settled_fee_usd,
                        "settled_refund_usd_cents": settled_refund_usd,
                        "settled_net_usd_cents": settled_net_usd,
                        "bank_fx_rate": f"{bank_fx:.6f}",
                        "settled_at_local": settled_local_str,
                        "settlement_date_local": settled_date_local,
                    }
                )

    # Inject 8 ORPHAN_SETTLEMENT rows (manual legacy settlements not in internal_orders)
    for orphan_idx in range(8):
        orphan_day = start_dt + timedelta(days=15 + orphan_idx * 4)
        orphan_ts_utc = datetime(
            orphan_day.year, orphan_day.month, orphan_day.day, 15, 30, 0, tzinfo=UTC
        )
        settled_local_str, settled_date_local = _format_local_wall_clock(
            orphan_ts_utc, "America/New_York"
        )
        settlement_counter += 1
        orphan_order_id = f"ORD-LEGACY-{orphan_idx + 1:04d}"
        gross_cents = int(rng.integers(25000, 120000))
        fee_cents = round(gross_cents * 0.015)
        settlement_rows.append(
            {
                "settlement_id": f"SET-{settlement_counter:07d}",
                "batch_id": f"BATCH-{settled_date_local.replace('-', '')}-US-MANUAL",
                "bank_name": "BANK_US_CHASE",
                "bank_timezone": "America/New_York",
                "order_id": orphan_order_id,
                "gateway_tx_id": f"GTX-LEGACY-{orphan_idx + 1:04d}",
                "merchant_id": "MERCH_001",
                "region": "US",
                "settlement_currency": "USD",
                "settled_gross_usd_cents": gross_cents,
                "settled_fee_usd_cents": fee_cents,
                "settled_refund_usd_cents": 0,
                "settled_net_usd_cents": gross_cents - fee_cents,
                "bank_fx_rate": "1.000000",
                "settled_at_local": settled_local_str,
                "settlement_date_local": settled_date_local,
            }
        )
        bug_counts["orphan_settlement_rows"] += 1
        injected_order_ids["orphan_settlement"].append(orphan_order_id)

    # Shuffle webhook arrival order slightly (out-of-order network delivery)
    perm = rng.permutation(len(webhook_events))
    webhook_events = [webhook_events[i] for i in perm]

    # Write outputs
    orders_path = out_dir / "internal_orders.csv"
    with orders_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(orders_rows[0].keys()))
        writer.writeheader()
        writer.writerows(orders_rows)

    webhooks_path = out_dir / "gateway_webhooks.jsonl"
    with webhooks_path.open("w", encoding="utf-8") as f:
        for ev in webhook_events:
            f.write(json.dumps(ev) + "\n")

    settlements_path = out_dir / "bank_settlements.csv"
    with settlements_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(settlement_rows[0].keys()))
        writer.writeheader()
        writer.writerows(settlement_rows)

    logs_path = out_dir / "supporting_logs.jsonl"
    with logs_path.open("w", encoding="utf-8") as f:
        for log_rec in ops_logs:
            f.write(json.dumps(log_rec) + "\n")

    manifest = {
        "seed": cfg.seed,
        "start_date": cfg.start_date,
        "num_days": cfg.num_days,
        "row_counts": {
            "internal_orders": len(orders_rows),
            "gateway_webhooks": len(webhook_events),
            "bank_settlements": len(settlement_rows),
            "supporting_logs": len(ops_logs),
        },
        "injected_bug_counts": bug_counts,
        "injected_order_ids": injected_order_ids,
        "ground_truth_anomalies": ground_truth_anomalies,
    }
    manifest_path = out_dir / "ground_truth_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    return manifest


if __name__ == "__main__":
    summary = generate_dataset()
    print(json.dumps(summary["row_counts"], indent=2))
    print(json.dumps(summary["injected_bug_counts"], indent=2))
