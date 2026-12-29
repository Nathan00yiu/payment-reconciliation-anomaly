"""Configuration and merchant catalog for synthetic payment data generation."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class MerchantProfile:
    merchant_id: str
    name: str
    region: str
    currency: str
    bank_name: str
    bank_timezone: str
    base_refund_rate: float
    fee_pct: float
    fixed_fee_usd_cents: int
    avg_order_usd_cents: int
    base_settlement_lag_hours: float


DEFAULT_MERCHANTS: tuple[MerchantProfile, ...] = (
    MerchantProfile(
        merchant_id="MERCH_001",
        name="NorthStar Commerce",
        region="US",
        currency="USD",
        bank_name="BANK_US_CHASE",
        bank_timezone="America/New_York",
        base_refund_rate=0.025,
        fee_pct=0.029,
        fixed_fee_usd_cents=30,
        avg_order_usd_cents=9500,
        base_settlement_lag_hours=28.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_002",
        name="Apex Digital Goods",
        region="US",
        currency="USD",
        bank_name="BANK_US_CHASE",
        bank_timezone="America/New_York",
        base_refund_rate=0.030,
        fee_pct=0.029,
        fixed_fee_usd_cents=30,
        avg_order_usd_cents=6200,
        base_settlement_lag_hours=28.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_003",
        name="EuroStyle Retail",
        region="EU",
        currency="EUR",
        bank_name="BANK_EU_DEUTSCHE",
        bank_timezone="Europe/Berlin",
        base_refund_rate=0.030,
        fee_pct=0.026,
        fixed_fee_usd_cents=27,
        avg_order_usd_cents=11500,
        base_settlement_lag_hours=34.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_004",
        name="NordicCloud SaaS",
        region="EU",
        currency="EUR",
        bank_name="BANK_EU_DEUTSCHE",
        bank_timezone="Europe/Berlin",
        base_refund_rate=0.022,
        fee_pct=0.026,
        fixed_fee_usd_cents=27,
        avg_order_usd_cents=14000,
        base_settlement_lag_hours=34.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_005",
        name="Thames Market Ltd",
        region="UK",
        currency="GBP",
        bank_name="BANK_UK_BARCLAYS",
        bank_timezone="Europe/London",
        base_refund_rate=0.028,
        fee_pct=0.025,
        fixed_fee_usd_cents=25,
        avg_order_usd_cents=8800,
        base_settlement_lag_hours=30.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_006",
        name="Sakura Electronics",
        region="APAC",
        currency="JPY",
        bank_name="BANK_APAC_MUFG",
        bank_timezone="Asia/Tokyo",
        base_refund_rate=0.020,
        fee_pct=0.031,
        fixed_fee_usd_cents=28,
        avg_order_usd_cents=12500,
        base_settlement_lag_hours=38.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_007",
        name="Straits Travel Hub",
        region="APAC",
        currency="USD",
        bank_name="BANK_APAC_DBS",
        bank_timezone="Asia/Singapore",
        base_refund_rate=0.025,
        fee_pct=0.029,
        fixed_fee_usd_cents=30,
        avg_order_usd_cents=16000,
        base_settlement_lag_hours=36.0,
    ),
    MerchantProfile(
        merchant_id="MERCH_008",
        name="Pacific Wellness Co",
        region="US",
        currency="USD",
        bank_name="BANK_US_PACIFIC",
        bank_timezone="America/Los_Angeles",
        base_refund_rate=0.027,
        fee_pct=0.029,
        fixed_fee_usd_cents=30,
        avg_order_usd_cents=7800,
        base_settlement_lag_hours=26.0,
    ),
)

BASE_FX_TO_USD: dict[str, float] = {
    "USD": 1.0000,
    "EUR": 1.0850,
    "GBP": 1.2700,
    "JPY": 0.0067,
}

# Minor unit multiplier (100 for cents/pence, 1 for JPY)
CURRENCY_MINOR_FACTOR: dict[str, int] = {
    "USD": 100,
    "EUR": 100,
    "GBP": 100,
    "JPY": 1,
}


@dataclass
class GeneratorConfig:
    seed: int = 42
    start_date: str = "2026-01-01"
    num_days: int = 60
    orders_per_merchant_day: int = 28
    output_dir: Path = field(default_factory=lambda: Path("data/raw"))
    exact_duplicate_webhook_rate: float = 0.04
    logical_duplicate_webhook_rate: float = 0.015
    partial_refund_split_rate: float = 0.45
    fx_rounding_noise_rate: float = 0.35
