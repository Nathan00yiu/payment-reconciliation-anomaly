"""Adapters for mapping real-world payment exports (e.g., Stripe) to canonical raw files.

Outputs the 3 canonical input files expected by Stages 2-4 (`--skip-generate`):
  - internal_orders.csv
  - gateway_webhooks.jsonl
  - bank_settlements.csv
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

STRIPE_EVENT_MAP: dict[str, str] = {
    "charge.succeeded": "payment.captured",
    "payment_intent.succeeded": "payment.captured",
    "payment.captured": "payment.captured",
    "charge.refunded": "refund.succeeded",
    "refund.created": "refund.succeeded",
    "refund.succeeded": "refund.succeeded",
    "charge.dispute.created": "chargeback.opened",
    "chargeback.opened": "chargeback.opened",
}


def _to_cents(raw_value: Any) -> int:
    """Convert a major-unit string (e.g. '49.99' or '-12.50') or int to integer cents."""
    if raw_value is None or str(raw_value).strip() == "":
        return 0
    return round(float(str(raw_value).replace(",", "").strip()) * 100)


def _normalize_iso_utc(raw_ts: Any) -> str:
    """Normalize Unix epoch seconds or ISO/Stripe timestamp string to ISO-8601 UTC."""
    if isinstance(raw_ts, (int, float)):
        return datetime.fromtimestamp(float(raw_ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    text = str(raw_ts).strip()
    if text.isdigit():
        return datetime.fromtimestamp(float(text), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    cleaned = text.replace(" ", "T")
    if cleaned.endswith("Z") or "+" in cleaned[10:] or "-" in cleaned[10:]:
        return cleaned
    return f"{cleaned}Z"


def adapt_stripe_exports(
    orders_csv: Path,
    stripe_events_jsonl: Path,
    stripe_balance_csv: Path,
    output_dir: Path,
    merchant_id: str = "MERCH_STRIPE",
    region: str = "US",
    bank_name: str = "STRIPE_SETTLEMENT",
    bank_timezone: str = "UTC",
) -> dict[str, int]:
    """Convert real Stripe exports + internal orders CSV into canonical `data/raw/` inputs.

    Expected input formats:
      - `orders_csv`: CSV with columns `order_id`, `created_at_utc`, `currency`, `gross_amount`
        (major units, e.g. 99.50), optional `expected_fee` (defaults to 2.9% + $0.30),
        optional `customer_id`, `merchant_id`, `region`, `fx_rate`.
      - `stripe_events_jsonl`: JSONL of Stripe Event objects (`id`, `type`, `created`,
        `data.object.{id, amount, currency, metadata.order_id, fee}`).
      - `stripe_balance_csv`: Stripe Dashboard Balance Transactions CSV (`id`, `Type`,
        `Amount`, `Fee`, `Net`, `Currency`, `Created (UTC)` / `Available On (UTC)`,
        and `order_id` or `metadata[order_id]` or `Description`).
    """
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Internal orders -> internal_orders.csv
    out_orders: list[dict[str, Any]] = []
    with Path(orders_csv).open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            ccy = str(row.get("currency", "USD")).upper()
            fx_rate = float(row.get("fx_rate") or 1.0)
            gross_cents = (
                int(row["gross_amount_minor"])
                if row.get("gross_amount_minor")
                else _to_cents(row.get("gross_amount", 0))
            )
            usd_cents = (
                int(row["expected_usd_cents"])
                if row.get("expected_usd_cents")
                else round(gross_cents * fx_rate)
            )
            fee_cents = (
                int(row["expected_fee_usd_cents"])
                if row.get("expected_fee_usd_cents")
                else (
                    _to_cents(row["expected_fee"])
                    if row.get("expected_fee") not in (None, "")
                    else round(usd_cents * 0.029) + 30
                )
            )
            out_orders.append(
                {
                    "order_id": str(row["order_id"]).strip(),
                    "merchant_id": str(row.get("merchant_id") or merchant_id).strip(),
                    "customer_id": str(row.get("customer_id") or "CUST-UNKNOWN").strip(),
                    "region": str(row.get("region") or region).upper().strip(),
                    "currency": ccy,
                    "gross_amount_minor": gross_cents,
                    "expected_fx_rate": f"{fx_rate:.6f}",
                    "expected_usd_cents": usd_cents,
                    "expected_fee_usd_cents": fee_cents,
                    "expected_net_usd_cents": usd_cents - fee_cents,
                    "order_status": str(row.get("order_status") or "PAID").upper().strip(),
                    "created_at_utc": _normalize_iso_utc(row["created_at_utc"]),
                }
            )

    orders_out_path = out_dir / "internal_orders.csv"
    with orders_out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(out_orders[0].keys()))
        writer.writeheader()
        writer.writerows(out_orders)

    # 2. Stripe Events JSONL -> gateway_webhooks.jsonl
    out_webhooks: list[dict[str, Any]] = []
    refund_seq_tracker: dict[str, int] = {}
    with Path(stripe_events_jsonl).open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            ev = json.loads(line)
            mapped_type = STRIPE_EVENT_MAP.get(str(ev.get("type") or ev.get("event_type", "")))
            if not mapped_type:
                continue

            obj = ev.get("data", {}).get("object", ev.get("payload", {}))
            metadata = obj.get("metadata", {}) or {}
            order_id = str(metadata.get("order_id") or obj.get("order_id") or "").strip()
            if not order_id:
                continue

            ccy = str(obj.get("currency", "USD")).upper()
            amount_minor = int(obj.get("amount") or obj.get("amount_minor") or 0)
            fx_rate = float(obj.get("fx_rate") or 1.0)
            amount_usd_cents = int(obj.get("amount_usd_cents") or round(amount_minor * fx_rate))
            fee_usd_cents = int(
                obj.get("fee_usd_cents")
                or obj.get("fee")
                or (round(amount_usd_cents * 0.029) + 30 if mapped_type == "payment.captured" else 0)
            )
            if mapped_type == "refund.succeeded":
                refund_seq_tracker[order_id] = refund_seq_tracker.get(order_id, 0) + 1
                ref_seq = int(obj.get("refund_seq") or refund_seq_tracker[order_id])
            else:
                ref_seq = 0

            out_webhooks.append(
                {
                    "event_id": str(ev.get("id") or ev.get("event_id")),
                    "event_type": mapped_type,
                    "created_at": _normalize_iso_utc(ev.get("created") or ev.get("created_at")),
                    "delivery_attempt": int(ev.get("delivery_attempt") or 1),
                    "gateway": "stripe",
                    "payload": {
                        "gateway_tx_id": str(obj.get("id") or obj.get("gateway_tx_id") or ""),
                        "order_id": order_id,
                        "merchant_id": str(metadata.get("merchant_id") or merchant_id),
                        "region": str(metadata.get("region") or region).upper(),
                        "currency": ccy,
                        "amount_minor": amount_minor,
                        "fx_rate": fx_rate,
                        "amount_usd_cents": amount_usd_cents,
                        "fee_usd_cents": fee_usd_cents,
                        "refund_seq": ref_seq,
                        "reason": str(obj.get("reason") or mapped_type),
                    },
                }
            )

    webhooks_out_path = out_dir / "gateway_webhooks.jsonl"
    with webhooks_out_path.open("w", encoding="utf-8") as f:
        for wh in out_webhooks:
            f.write(json.dumps(wh) + "\n")

    # 3. Stripe Balance Transactions CSV -> bank_settlements.csv
    out_settlements: list[dict[str, Any]] = []
    with Path(stripe_balance_csv).open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            tx_type = str(row.get("Type") or row.get("type") or "charge").lower()
            if tx_type not in ("charge", "payment", "refund"):
                continue

            order_id = str(
                row.get("order_id")
                or row.get("metadata[order_id]")
                or row.get("Description")
                or ""
            ).strip()
            if not order_id:
                continue

            amount_cents = _to_cents(row.get("Amount") or row.get("amount") or 0)
            fee_cents = abs(_to_cents(row.get("Fee") or row.get("fee") or 0))
            if tx_type == "refund":
                gross_cents = 0
                refund_cents = abs(amount_cents)
            else:
                gross_cents = abs(amount_cents)
                refund_cents = 0
            net_cents = gross_cents - fee_cents - refund_cents

            settled_raw = str(
                row.get("Available On (UTC)")
                or row.get("Created (UTC)")
                or row.get("settled_at_local")
                or ""
            ).strip()
            settled_local = settled_raw.replace("T", " ").rstrip("Z")[:19]
            settled_date = settled_local[:10]

            out_settlements.append(
                {
                    "settlement_id": str(row.get("id") or row.get("settlement_id")),
                    "batch_id": str(row.get("Transfer") or row.get("batch_id") or f"STRIPE-{settled_date}"),
                    "bank_name": bank_name,
                    "bank_timezone": bank_timezone,
                    "order_id": order_id,
                    "gateway_tx_id": str(row.get("Source") or row.get("gateway_tx_id") or ""),
                    "merchant_id": str(row.get("merchant_id") or merchant_id),
                    "region": str(row.get("region") or region).upper(),
                    "settlement_currency": str(row.get("Currency") or "USD").upper(),
                    "settled_gross_usd_cents": gross_cents,
                    "settled_fee_usd_cents": fee_cents,
                    "settled_refund_usd_cents": refund_cents,
                    "settled_net_usd_cents": net_cents,
                    "bank_fx_rate": f"{float(row.get('Exchange Rate') or 1.0):.6f}",
                    "settled_at_local": settled_local,
                    "settlement_date_local": settled_date,
                }
            )

    settlements_out_path = out_dir / "bank_settlements.csv"
    with settlements_out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(out_settlements[0].keys()))
        writer.writeheader()
        writer.writerows(out_settlements)

    return {
        "internal_orders": len(out_orders),
        "gateway_webhooks": len(out_webhooks),
        "bank_settlements": len(out_settlements),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Adapt real-world payment exports into canonical data/raw/ files."
    )
    sub = parser.add_subparsers(dest="provider", required=True)

    stripe_p = sub.add_parser("stripe", help="Convert Stripe Events JSONL + Balance CSV + Internal Orders CSV.")
    stripe_p.add_argument("--orders", type=Path, required=True, help="Path to internal orders CSV.")
    stripe_p.add_argument("--events", type=Path, required=True, help="Path to Stripe events JSONL.")
    stripe_p.add_argument("--balance", type=Path, required=True, help="Path to Stripe balance transactions CSV.")
    stripe_p.add_argument("--output-dir", type=Path, default=Path("data/real_raw"), help="Output directory.")
    stripe_p.add_argument("--merchant-id", default="MERCH_STRIPE")
    stripe_p.add_argument("--region", default="US")
    stripe_p.add_argument("--bank-timezone", default="UTC")

    args = parser.parse_args()
    if args.provider == "stripe":
        counts = adapt_stripe_exports(
            orders_csv=args.orders,
            stripe_events_jsonl=args.events,
            stripe_balance_csv=args.balance,
            output_dir=args.output_dir,
            merchant_id=args.merchant_id,
            region=args.region,
            bank_timezone=args.bank_timezone,
        )
        print(json.dumps(counts, indent=2))


if __name__ == "__main__":
    main()
