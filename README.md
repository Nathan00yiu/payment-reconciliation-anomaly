# Automated Payment Reconciliation & Root-Cause Triage

[![CI & Deploy Dashboard](https://github.com/Nathan00yiu/payment-reconciliation-anomaly/actions/workflows/ci-pages.yml/badge.svg)](https://github.com/Nathan00yiu/payment-reconciliation-anomaly/actions/workflows/ci-pages.yml)
[![Live FinOps Dashboard](https://img.shields.io/badge/Live%20Dashboard-PayRecon%20Ops-1e40af)](https://nathan00yiu.github.io/payment-reconciliation-anomaly/)

> **Live Interactive Dashboard:** https://nathan00yiu.github.io/payment-reconciliation-anomaly/  
> Explore the reconciliation ledger, click any order to inspect its cross-system webhook/bank audit drawer, test the in-browser CSV/JSONL uploader, or run queries in the sandboxed SQL Workbench & Pipeline Terminal.

An end-to-end payment data engineering and applied AI pipeline that reconciles messy multi-source financial extracts in **DuckDB + dbt**, detects statistical operational drift via **causal rolling z-scores + Isolation Forest**, and feeds **only flagged discrepancies** to a **grounded LLM triage agent** that queries read-only supporting logs and outputs citation-verified investigation tickets.

---

## Architecture

```mermaid
flowchart LR
    RAW["Raw Sources\n- internal_orders.csv (UTC)\n- gateway_webhooks.jsonl (mixed TZ + dups)\n- bank_settlements.csv (bank-local TZ)\n- supporting_logs.jsonl"]
    DBT["DuckDB + dbt Reconciliation\n- 2-stage webhook dedup\n- UTC timezone normalization\n- Minor-unit 3-way ledger\n- 4 exact-balance singular tests"]
    STAT["Statistical Anomaly Detection\n- 14d causal trimmed z-score\n- Multivariate Isolation Forest\n- Ground-truth FPR/Recall eval"]
    AGENT["Grounded LLM Triage Agent\n- Gemini Interactions API (gemini-helium)\n  or offline deterministic fallback\n- Read-only DuckDB & log tools\n- DuckDB citation verifier"]

    RAW --> DBT
    DBT -->|"99.40% Auto-Resolved\n(MATCHED + ±2¢ FX)"| CLOSED["Closed Deterministically"]
    DBT -->|"0.60% Flagged (82 rows)"| AGENT
    DBT -->|"480 merchant-days"| STAT
    STAT -->|"20 alerts -> 4 clusters"| AGENT
    AGENT --> TICKETS["12 Verified Investigation Tickets\n(100% cited IDs verified)"]
```

See [docs/architecture.md](docs/architecture.md) for the full decision-boundary matrix, DuckDB data contracts, and statistical baseline design notes.

---

## Results & Benchmark Metrics

Measured end-to-end on the reproducible 60-day seeded dataset (`seed=42`, 8 merchants, 4 regions, 4 currencies: `USD`, `EUR`, `GBP`, `JPY`):

### Pipeline Runtime & Boundary Efficiency

| Stage | Key Outcome | Runtime (s) |
| :--- | :--- | ---: |
| **1. Data Ingestion (`src/ingestion/`)** | 13,557 orders, 14,905 webhooks, 13,537 settlements, 15 ops logs | 0.41 |
| **2. Deterministic Reconciliation (`DuckDB + dbt`)** | **99.40%** auto-resolved by SQL (`13,483 / 13,565`); **82** flagged (`$8,018.59`); all dbt schema + exact-balance tests passed | 4.22 |
| **3. Statistical Anomaly Detection (`src/anomaly_detection/`)** | 480 merchant-days evaluated → **20** alerts across refund spikes, clearing lag drift & discrepancy spikes | 0.30 |
| **4. Grounded LLM Triage (`src/triage_agent/`)** | **12** verified investigation tickets (**99.91%** LLM volume reduction vs. raw ledger); **100%** citation accuracy | 1.16 |
| **Total End-to-End** | Full 4-stage pipeline + dbt build/tests + evaluation | **6.09** |

### Deterministic Reconciliation Breakdown

| Status | Row Count | Share | Abs. Variance (USD) | Routed to LLM? |
| :--- | ---: | ---: | ---: | :---: |
| `MATCHED` | 11,138 | 82.11% | \$0.00 | No |
| `MATCHED_WITH_ROUNDING_TOLERANCE` (±2¢ non-USD FX) | 2,345 | 17.29% | \$35.48 | No |
| `AMOUNT_MISMATCH` | 41 | 0.30% | \$108.66 | **Yes** |
| `MISSING_SETTLEMENT` | 24 | 0.18% | \$2,119.38 | **Yes** |
| `ORPHAN_SETTLEMENT` | 8 | 0.06% | \$5,516.13 | **Yes** |
| `OVER_REFUND` | 5 | 0.04% | \$0.00 | **Yes** |
| `MISSING_GATEWAY_CAPTURE` | 4 | 0.03% | \$274.42 | **Yes** |
| **Suppressed Duplicate Webhooks** (`stg_webhook_duplicates`) | **794** | — | 596 exact + 198 logical | Audited in SQL |

### Anomaly Detection Evaluation (vs. Ground-Truth Manifest)

Evaluated over **480 merchant-days** (`19` injected anomalous merchant-days, `461` normal merchant-days):

| Detector | TP | FP | FN | TN | Precision | Recall | F1 | False-Positive Rate (FPR) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Ensemble (Causal Trimmed Z-Score + Isolation Forest)** | **19** | **1** | **0** | **460** | **95.00%** | **100.00%** | **0.9744** | **0.22%** |
| Causal Trimmed Rolling Z-Score Only | 19 | 1 | 0 | 460 | 95.00% | 100.00% | 0.9744 | 0.22% |
| Raw Isolation Forest (`contamination=0.04`) | 15 | 2 | 4 | 459 | 88.24% | 78.95% | 0.8333 | 0.43% |

> **Why FPR is 0.22% (not 1%+):** Early iteration with a naive daily rolling median yielded `FPR = 1.08%` (`5 FP`) because sparse ~2.5% daily refund rates collapse to a `0.0` median. Switching to a strictly causal 14-day upper-trimmed mean with a binomial standard-error floor and minimum refunded-order count guard (`>= 5`) eliminated 4 of 5 false positives and recovered the final day of the multi-day refund spike (`Recall: 94.74% -> 100.00%`).

---

## Quickstart (One-Command Setup)

### Prerequisites
- Python 3.11–3.13
- [`uv`](https://docs.astral.sh/uv/)

### Run End-to-End Pipeline

```bash
uv sync && uv run python -m src.pipeline
```

By default, if `GEMINI_API_KEY` is exported in the environment, Stage 4 calls the **Google Gemini Interactions API** (`google-genai` SDK, `gemini-helium`); when unset, it runs the exact same read-only DuckDB/log investigative tools in `deterministic_local` mode so CI and local runs succeed with zero API keys:

```bash
# Optional: run Stage 4 with live Gemini API
export GEMINI_API_KEY="your-key"
uv run python -m src.pipeline --triage-mode gemini
```

### Launch the Live FinOps Dashboard (Upload + SQL Workbench + Pipeline Terminal)

Run the live Python server to upload real CSV/JSONL files, execute live `dbt build` & exact-balance tests, query DuckDB via a sandboxed read-only **SQL Workbench** (`enable_external_access=false`), and run allowlisted commands (`tables`, `schema`, `inspect <order_id>`, `dbt test`, `reconcile`) in the **Pipeline Terminal**:

```bash
uv run python -m src.dashboard.server --port 8501
# Open http://127.0.0.1:8501/
```

Or publish the self-contained static snapshot at [docs/index.html](docs/index.html) automatically via the included GitHub Actions workflow ([.github/workflows/ci-pages.yml](.github/workflows/ci-pages.yml)) — on every push to `main`, it runs `ruff`, `pytest`, and `python -m src.pipeline`, then deploys `docs/` to GitHub Pages (`Settings → Pages → Source: GitHub Actions`). To host the live upload + SQL backend, deploy the included [Dockerfile](Dockerfile) to Render / Fly.io / Railway:

```bash
docker build -t payment-recon .
docker run --rm -p 8501:8501 payment-recon
```

### Run Automated Test Suite & Linter

```bash
uv run pytest --timeout=60 -v --tb=short
uv run ruff check src tests
```

### Run with Docker

```bash
docker build -t payment-recon .
docker run --rm -p 8501:8501 payment-recon
# Live dashboard + upload + SQL console at http://127.0.0.1:8501/
```

---

## Running on Real Data

You can run Stages 2–4 (`dbt` reconciliation → anomaly detection → triage agent) directly on your own exports without invoking the synthetic generator by passing `--input-dir` and `--skip-generate`.

### Option A: Convert Real Stripe Exports

Use the built-in Stripe adapter (`src/ingestion/adapters.py`) to map your internal orders CSV, Stripe Events JSONL (`charge.succeeded`, `payment_intent.succeeded`, `charge.refunded`, `refund.created`), and Stripe Balance Transactions CSV into the canonical 3-file layout:

```bash
# 1. Adapt Stripe exports to canonical files
uv run python -m src.ingestion.adapters stripe \
  --orders path/to/orders.csv \
  --events path/to/stripe_events.jsonl \
  --balance path/to/stripe_balance_transactions.csv \
  --output-dir data/real_raw

# 2. Run reconciliation, anomaly detection, and grounded triage on your real data
uv run python -m src.pipeline \
  --input-dir data/real_raw \
  --output-dir data/real_processed \
  --skip-generate
```

### Option B: Bring Your Own Canonical Files

Place the 3 required files into any folder (e.g. `data/my_exports/`) and run with `--skip-generate` (`supporting_logs.jsonl` and `ground_truth_manifest.json` are optional on real data):

| File | Required Fields |
| :--- | :--- |
| `internal_orders.csv` | `order_id`, `merchant_id`, `customer_id`, `region`, `currency`, `gross_amount_minor`, `expected_fx_rate`, `expected_usd_cents`, `expected_fee_usd_cents`, `expected_net_usd_cents`, `order_status`, `created_at_utc` |
| `gateway_webhooks.jsonl` | `event_id`, `event_type` (`payment.captured` / `refund.succeeded` / `chargeback.opened`), `created_at` (ISO-8601), `delivery_attempt`, `gateway`, `payload.{gateway_tx_id, order_id, merchant_id, region, currency, amount_minor, fx_rate, amount_usd_cents, fee_usd_cents, refund_seq, reason}` |
| `bank_settlements.csv` | `settlement_id`, `batch_id`, `bank_name`, `bank_timezone` (IANA TZ, e.g. `America/New_York`), `order_id`, `gateway_tx_id`, `merchant_id`, `region`, `settlement_currency`, `settled_gross_usd_cents`, `settled_fee_usd_cents`, `settled_refund_usd_cents`, `settled_net_usd_cents`, `bank_fx_rate`, `settled_at_local`, `settlement_date_local` |
| `supporting_logs.jsonl` *(optional)* | `log_id`, `timestamp_utc`, `service`, `severity`, `merchant_id`, `region`, `bank_name`, `event_code`, `message` |

```bash
uv run python -m src.pipeline --input-dir data/my_exports --output-dir data/my_processed --skip-generate
```

---

## Project Structure

```text
01-payment-reconciliation-anomaly/
├── .github/workflows/
│   └── ci-pages.yml                     # Automated ruff + pytest + DuckDB rebuild + GitHub Pages deploy
├── data/
│   ├── raw/                             # Generated raw extracts, ops logs, ground-truth manifest
│   └── processed/                       # DuckDB warehouse, anomaly alerts, triage tickets, metrics
├── docs/
│   ├── architecture.md                  # Detailed architecture, data contracts & design decisions
│   └── index.html                       # Self-contained GitHub Pages FinOps dashboard snapshot
├── src/
│   ├── dashboard/                       # DuckDB exporter, live upload server, SQL/CLI sandbox & UI
│   ├── ingestion/
│   │   ├── config.py                    # Merchant catalog, FX profiles, generator config
│   │   ├── generator.py                 # Seeded 3-source generator + injected enterprise bugs
│   │   └── adapters.py                  # Real-data export adapters (Stripe Events + Balance CSV)
│   ├── transformations/
│   │   ├── runner.py                    # DuckDB loader + dbt build/test orchestrator
│   │   └── dbt_project/
│   │       ├── models/staging/          # UTC alignment, 2-stage dedup, duplicate audit table
│   │       ├── models/intermediate/     # Gateway & bank per-order ledgers
│   │       ├── models/marts/            # fct_payment_reconciliation & mart_daily_merchant_metrics
│   │       └── tests/                   # 4 singular exact-balance & conservation SQL tests
│   ├── anomaly_detection/
│   │   ├── detector.py                  # Causal rolling z-score + Isolation Forest detector
│   │   └── evaluator.py                 # Precision / Recall / F1 / FPR evaluator vs. ground truth
│   ├── triage_agent/
│   │   ├── schemas.py                   # Strict Pydantic InvestigationTicket contract
│   │   ├── tools.py                     # Read-only DuckDB/log tools + citation verifier guardrail
│   │   └── agent.py                     # Incident bundler + Gemini / deterministic triage agent
│   └── pipeline.py                      # End-to-end timed CLI orchestrator
├── tests/
│   ├── conftest.py                      # Isolated session-scoped end-to-end fixture
│   ├── test_ingestion.py                # Reproducibility & bug injection assertions
│   ├── test_reconciliation.py           # dbt build, dedup integrity, exact balance & TZ tests
│   ├── test_anomaly_detection.py        # FPR/Recall thresholds & zero-leakage mutation test
│   ├── test_triage_agent.py             # Boundary enforcement, hallucination rejection & smoke eval
│   ├── test_real_data_mode.py           # Stripe export adapter & --skip-generate end-to-end tests
│   ├── test_dashboard.py                # Static HTML dashboard export verification
│   └── test_live_server.py              # Live upload, SQL sandbox security & CLI allowlist tests
├── Dockerfile
└── pyproject.toml
```

---

## Trade-offs & What Breaks at 100x Scale

At **100x scale** (~1.35M orders / 60 days, ~25k orders/day across 80+ merchants, or ~10M+ webhooks/month):

1. **DuckDB Full-Refresh Rebuild (`~4.2s` → minutes / single-writer lock):**
   - *Current trade-off:* Full-refresh `CREATE OR REPLACE TABLE` in a local DuckDB file gives sub-5s local iteration and zero cloud infra cost.
   - *What breaks:* Single-writer file locks block concurrent ingestion + dbt + triage reads, and full table rebuilds over 100M+ rows exhaust local memory/I/O.
   - *100x fix:* Migrate dbt target to BigQuery/Snowflake/ClickHouse with **incremental dbt models** partitioned by `order_date_utc` (7-day rolling lookback window for late-arriving settlements) and clustered by `(merchant_id, reconciliation_status)`.
2. **Batch Deduplication vs. Real-Time Webhook Ingestion:**
   - *Current trade-off:* Deduplicating webhooks in SQL staging is simple, auditable, and idempotent.
   - *What breaks:* Downstream fraud/fulfillment systems waiting on batch dbt runs can double-ship or miss payment capture timeouts for hours.
   - *100x fix:* Place an idempotent deduplication cache (Redis / DynamoDB keyed on `event_id` + `(order_id, event_type, refund_seq)`) at the Kafka/PubSub consumer edge, while retaining dbt's SQL audit check as a T+1 reconciliation backstop.
3. **Univariate Trimmed Z-Score & Global Isolation Forest:**
   - *Current trade-off:* 14-day rolling windows work cleanly for stationary daily volume without weekly/holiday seasonality.
   - *What breaks:* Black Friday surges, Monday bank-holiday settlement lags, and long-tail micro-merchants (3 orders/day) spike false positives.
   - *100x fix:* Add day-of-week & bank-holiday calendar features (STL decomposition or hierarchical Empirical Bayes shrinkage across merchant tiers) and fit per-tier Isolation Forests on materialized feature tables.
4. **Synchronous LLM Triage & Log Scanning:**
   - *Current trade-off:* Linearly scanning `supporting_logs.jsonl` and synchronously issuing 12 triage calls takes ~1.2s locally.
   - *What breaks:* Millions of operational log lines cannot be linearly scanned in Python, and burst outages generating 500+ flagged clusters hit LLM rate limits and inflate latency.
   - *100x fix:* Index operational logs in OpenSearch/BigQuery/Cloud Logging with inverted indexes, deduplicate correlated regional incidents before LLM dispatch, run triage workers asynchronously with exponential backoff, and add a human-in-the-loop (HITL) feedback loop to continuously tune anomaly thresholds and prompt rubrics.
