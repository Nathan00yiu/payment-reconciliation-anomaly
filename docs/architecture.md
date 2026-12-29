# System Architecture — Automated Payment Reconciliation & Root-Cause Triage

## 1. Design Principle: Drawing the Right Engineering Boundary

Enterprise payment ops fail when teams put the wrong tool in the wrong layer:
- **Running LLMs on raw ledgers** is expensive, slow, non-deterministic, and prone to arithmetic hallucination.
- **Using pure SQL for drift/spikes** misses gradual regime changes (e.g., clearing latency creeping from 36h to 112h) and multivariate failures.
- **Using ML to do 3-way accounting balance checks** throws away exact cent-level guarantees.

This system enforces a strict **three-layer funnel**:

```mermaid
flowchart LR
    subgraph S1["1. Raw Multi-Source Ingestion (src/ingestion/)"]
        O["internal_orders.csv\n(UTC, integer minor units)"]
        W["gateway_webhooks.jsonl\n(mixed offsets, exact & logical dups,\npartial/over refunds)"]
        B["bank_settlements.csv\n(bank-local wall-clock TZ,\nFX rounding, missing/orphan rows)"]
        L["supporting_logs.jsonl\n(deploys, SFTP, clearing, ops alerts)"]
    end

    subgraph S2["2. Deterministic Reconciliation (DuckDB + dbt)"]
        STG["Staging Layer\n- UTC normalization\n- 2-stage webhook dedup\n- Minor-unit casting"]
        INT["Intermediate Ledgers\n- int_gateway_order_ledger\n- int_bank_order_ledger"]
        FCT["fct_payment_reconciliation\n+ 4 Singular Exact-Balance Tests\n+ Schema DQ Tests"]
        MART["mart_daily_merchant_metrics\n(480 merchant-days)"]
        STG --> INT --> FCT --> MART
    end

    subgraph S3["3. Statistical Anomaly Detection (src/anomaly_detection/)"]
        RZ["Causal Rolling Robust Z-Score\n(14d lagging window, trimmed mean\n+ binomial SE floor, zero leakage)"]
        IF["Multivariate Isolation Forest\n(standardized residual vectors)"]
        ALERTS["fct_anomaly_alerts\n(Precision 95%, Recall 100%, FPR 0.22%)"]
        RZ --> ALERTS
        IF --> ALERTS
    end

    subgraph S4["4. Grounded LLM Root-Cause Triage (src/triage_agent/)"]
        GATE{"Strict Gating\nONLY flagged exceptions\n+ anomaly clusters\n(99.91% volume cut)"}
        TOOLS["Read-Only TriageToolbox\n- query_reconciliation_exceptions\n- query_anomaly_transactions\n- search_supporting_logs\n- get_transaction_timeline"]
        LLM["Gemini Interactions API (gemini-helium)\nor Deterministic Local Fallback"]
        GUARD["Citation Verifier Guardrail\n(100% cited IDs verified in DuckDB)"]
        TICKETS["Structured InvestigationTickets\n(Pydantic JSON + DuckDB)"]
        GATE --> TOOLS --> LLM --> GUARD --> TICKETS
    end

    O --> STG
    W --> STG
    B --> STG
    FCT -->|"99.40% Resolved\n(MATCHED / ±2¢ FX Tolerance)"| DONE["Auto-Closed\n(Never Touches LLM)"]
    FCT -->|"0.60% Flagged\n(82 Exceptions)"| GATE
    ALERTS --> GATE
    L --> TOOLS
```

---

## 2. Decision Boundary Matrix

| Responsibility | Layer | Implementation | Why This Layer? |
| :--- | :--- | :--- | :--- |
| Exact & logical webhook deduplication | Deterministic SQL | `stg_gateway_webhooks_raw` (2-stage `ROW_NUMBER()`) | Must preserve exact audit trail (`raw == canonical + dups`) with zero silent drops. |
| Cross-timezone alignment | Deterministic SQL | `CAST(... AS TIMESTAMPTZ)` + `timezone(bank_timezone, ts)` | Eliminates false midnight-boundary mismatches and negative settlement lags. |
| Cent-level balance & ±2¢ FX tolerance | Deterministic SQL + dbt Tests | `fct_payment_reconciliation` + 4 singular SQL tests | Accounting invariants must be mathematically exact (`0¢` on `MATCHED`, `≤2¢` non-USD on rounding). |
| Refund rate spikes & clearing lag drift | Statistical ML | Causal 14d upper-trimmed z-score + `IsolationForest` | Captures regime shifts on otherwise "reconciled" transactions (e.g., delayed settlements or checkout regressions). |
| Log correlation & ops ticket synthesis | Grounded LLM Agent | `TriageAgent` (`gemini-helium` / local fallback) + `TriageToolbox` | Excels at synthesizing unstructured ops logs + multi-table timelines into actionable tickets once volume is reduced by >99.9%. |
| Hallucination prevention | Deterministic Guardrail | `verify_ticket_citations()` against DuckDB | Rejects any ticket citing a non-existent or out-of-scope transaction ID before reaching ops teams. |

---

## 3. Data Contracts & DuckDB Schema

| Schema.Table | Grain | Purpose |
| :--- | :--- | :--- |
| `raw.internal_orders` | 1 row / internal order | Raw UTC order ledger with expected FX, gross, fee, and net USD cents. |
| `raw.gateway_webhooks` | 1 row / webhook delivery | Nested JSONL stream containing exact duplicates, logical retry duplicates, mixed timezone offsets, and partial refunds. |
| `raw.bank_settlements` | 1 row / bank settlement line | Daily bank batch CSVs with naive bank-local wall-clock timestamps and FX truncation. |
| `analytics.stg_webhook_duplicates` | 1 row / suppressed duplicate | Audit table preserving every suppressed `EXACT_EVENT_ID_DUPLICATE` and `LOGICAL_RETRY_DUPLICATE`. |
| `analytics.fct_payment_reconciliation` | 1 row / order (or orphan) | 3-way outer-joined ledger with deterministic `reconciliation_status` and `requires_llm_triage` boolean gate. |
| `analytics.mart_daily_merchant_metrics` | 1 row / `(metric_date, merchant_id)` | Daily KPI rollup (`refund_rate`, `avg_settlement_lag_hours`, `discrepancy_rate`, `net_unreconciled_usd`). |
| `analytics.fct_anomaly_alerts` | 1 row / statistical alert | Flagged merchant-day anomalies with rolling z-score, Isolation Forest score, and detector consensus. |
| `analytics.fct_triage_tickets` | 1 row / investigation ticket | Grounded, citation-verified investigation tickets ready for PagerDuty/Jira/Slack routing. |

---

## 4. Key Statistical Engineering Decisions

1. **Zero Look-Ahead Leakage:** Rolling baselines strictly use `.shift(1)` so day $t$ is scored exclusively against days $[t-14, t-1]$. Verified via a dedicated mutation unit test (`test_causal_rolling_zscore_has_no_future_leakage`).
2. **Preventing Zero-Median Collapse & Multi-Day Baseline Contamination:** On low-rate KPIs (~2.5% refund rate on ~28 daily orders), a naive rolling median collapses to `0.0`, inflating z-scores and causing false positives on random 3-refund days. Meanwhile, a naive rolling mean absorbs multi-day spikes and misses day 3–4 of an ongoing incident. Using a **causal upper-trimmed mean** (dropping the top 25% of the prior 14 days) combined with a **binomial standard-error floor** and a **minimum count guard (`>= 5` refunds)** reduced FPR from `1.08%` (`FP=5`) to `0.22%` (`FP=1`) while lifting Recall from `94.74%` to `100.00%`.
3. **Strict Temporal & Category Scoping in Log Retrieval:** `TriageToolbox.search_supporting_logs()` enforces a ±2-day temporal window around the flagged incident and filters out unrelated global/historical logs so uncorroborated discrepancies honestly report lower confidence (`0.72`) instead of misattributing unrelated past incidents.
