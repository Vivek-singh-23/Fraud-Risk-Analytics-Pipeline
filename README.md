# 🔍 Fraud Detection & Risk Analytics Pipeline

---

## 📋 Table of Contents

- [Business Objectives](#business-objectives)
- [Success Criteria](#success-criteria)
- [Technology Stack](#technology-stack)
- [Solution Approach](#solution-approach)
- [Architecture Overview](#architecture-overview)
- [Bronze Layer](#bronze-layer)
- [Silver Layer](#silver-layer)
- [Gold Layer](#gold-layer)
- [Orchestration Workflow](#orchestration-workflow)
- [Dshbord Reports](#dshbord-reports)
- [Key Deliverables](#key-deliverables)
- [Scope](#scope)

---

## 🎯 Business Objectives

| Objective | Target |
|-----------|--------|
| Fraud Detection Latency | Reduce from **14 hours → < 60 seconds** (>99% faster) |
| Payment Channel Coverage | Integrate **100%** of channels into a unified analytics layer |
| SAR Report Automation | **100%** automated, delivered daily by **07:00 AM** |
| PII Protection | Masking & tokenization on **100%** sensitive columns before Silver layer |
| Regulatory Compliance | Automate **100%** Basel III capital adequacy calculations with full auditability |

---

## ✅ Success Criteria

| Category | Criterion |
|----------|-----------|
| **Fraud Detection** | Detection latency reduced from 14 hours to under 60 seconds |
| **Data Integration** | All payment channels unified into a single transaction analytics layer |
| **Regulatory Reporting** | SAR reports generated automatically and available by 7:00 AM daily |
| **Risk & Compliance** | Basel III capital adequacy calculations automated with full auditability |
| **Data Privacy & Governance** | Column-level PII masking and tokenization implemented before Silver layer processing |
| **Scalability & Performance** | System supports high-volume transaction processing with consistent performance |

---

## 🛠️ Technology Stack

| Technology | Platform / Service |
|------------|-------------------|
| Data Warehouse | Delta Tables in **Databricks** |
| Data Processing | **Databricks** (PySpark) |
| Orchestration | **Databricks Jobs & Workflows** |
| Storage Layer | **Databricks Volumes** |
| Alerts & Monitoring | **Databricks Alerts** |

---

## 💡 Solution Approach

The pipeline adopts a **Medallion Architecture (Bronze → Silver → Gold)** to cleanly separate concerns:

```
Raw Data (Bronze) → Cleaned & Enriched Data (Silver) → Business Outputs (Gold)
```

- **Ingest** multi-channel data and build a unified transaction layer for consistent analytics
- **Apply** data cleaning, feature engineering, fraud detection, and PII masking in the Silver layer
- **Generate** regulatory and business outputs (SAR, risk metrics, Basel III) in the Gold layer using incremental processing
- **Ensure** scalability, auditability, and compliance through partitioning, watermarking, and governance controls

---

## 🏗️ Architecture Overview

```
DATA SOURCES          BRONZE LAYER             SILVER LAYER                    GOLD LAYER
─────────────         ────────────────         ──────────────────────────      ────────────────────
Merchants    ───►  merchants             ─►                                
UPI Txns     ───►  upi_transactions      ─►   unified_transactions         
NEFT/RTGS    ───►  neft_rtgs_transactions ─►  (via PII masking)            ─►  daily_risk_metrics
Card Txns    ───►  card_transactions      ─►   ↓                           
Customers    ───►  customers             ─►   transaction_features         ─►  SAR_report_feed
                        ↓                      ↓                           
                   abc_audit_log          ─►   fraud_alerts (rule-based)   ─►  capital_adequacy_summary
                                               ↓                           
                                          ─►   dim_customer_risk (SCD2)        Databricks Dashboard
```

---

## 🥉 Bronze Layer

### Objective
- Capture high-volume, multi-channel transaction data in **raw format**
- Ensure **lossless ingestion** with replay capability
- Act as the **single source of truth** for downstream layers

### Data Sources

| # | File | Format |
|---|------|--------|
| 1 | `card_transactions.json` | JSON |
| 2 | `upi_transactions.csv` | CSV |
| 3 | `neft_rtgs_transactions.xml` | XML (parsed) |
| 4 | `customers_corebanking.csv` | CSV |
| 5 | `merchant_master.csv` | CSV |

### Tasks Performed

**1.1 — Ingest All Transaction Sources into Bronze**  
Raw ingestion of all five source files into Delta tables with no transformations applied.

**1.2 — Audit-Balance-Control (ABC) Checks**

```
┌─────────────────────────────┐
│  1. CONFIGURATION & THRESHOLDS │  Set min/max record limits
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐
│  2. AUDIT CHECK             │  Validate record counts per batch
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐
│  3. BALANCE CHECK           │  Ensure sums match
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐
│  4. CONTROL CHECK           │  Detect duplicate IDs
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐
│  5. AUDIT LOG               │  Save check results
└──────────────┬──────────────┘
          ┌────┴────┐
        PASS      FAIL
          │         │
  Proceed to    Stop the
  Silver layer   pipeline
```

| Check | Description |
|-------|-------------|
| **A — Audit** | Validate record count per batch for Card, UPI, NEFT/RTGS; detect missing ingestion |
| **B — Balance** | Settlement reconciliation for NEFT/RTGS; compare sum of amounts vs header totals (with precision tolerance) |
| **C — Control** | Detect duplicate transactions within each source; identify cross-source ID collisions |

### Final Outcome
- Foundation of the data platform — all multi-channel data in raw form
- Lossless, scalable, and fault-tolerant ingestion with replay capability
- No transformations applied — preserves data integrity and auditability
- Single source of truth for Silver and Gold layers

---

## 🥈 Silver Layer

### Objective
- Transform raw Bronze data into **clean, structured, and enriched** datasets
- Apply data quality checks, deduplication, and standardization
- Perform **feature engineering** and **PII masking/tokenization** for secure analytics
- Create a unified, reliable data model for fraud detection and risk analysis

### Tasks Performed

#### 2.1 — PII Masking & Tokenization

| Field | Masking Method | Example |
|-------|---------------|---------|
| Card Number | Keep BIN (first 6) + last 4, mask middle | `411111XXXXXX1234` |
| PAN Number | HMAC-SHA256 with secret key (Databricks Secrets) | Hashed token |
| Mobile Number | Mask middle 6 digits | `98XXXXXX12` |
| Email | Mask local part except first 2 characters | `jo****@gmail.com` |
| Full Name | Pseudonymized via consistent lookup table | Fake name |
| IP Address | Last octet truncated (GDPR compliant) | `192.168.1.0` |

#### 2.2 — Unify All Transaction Sources (`silver.unified_transactions`)

- **Schema:** Single unified table — Card + UPI + NEFT/RTGS
- **Columns:** `txn_id`, `customer_id`, `channel`, `amount`, `time`, `status`, `merchant`, etc.
- **Currency:** Convert international transactions via exchange rate
- **Status normalization:** `SUCCESS / FAILED / PENDING / REVERSED`
- **Deduplication:** Remove same transaction appearing across multiple sources

#### 2.3 — Fraud Feature Engineering

| Feature | Description |
|---------|-------------|
| `txn_count_1h` | Transaction count in the last 1 hour |
| `amount_sum_1h` | Total amount transacted in last 1 hour |
| `distinct_merchants_1h` | Unique merchants visited in 1 hour |
| `distinct_countries_24h` | Unique countries in 24 hours |
| `time_since_last_txn` | Time gap from last transaction (seconds) |
| `amount_zscore` | Deviation from 30-day average behavior |

#### 2.4 — Rules-Based Fraud Flagging

| Rule | Condition |
|------|-----------|
| **Velocity Breach** | `txn_count_1h > 10` OR `amount_sum_1h > ₹500K` |
| **High Amount** | International transaction AND `amount > ₹100K` |
| **Impossible Travel** | More than 3 distinct countries in 24 hours |
| **Blacklisted Merchant** | Merchant present in blacklist |
| **Risk Rule** | Blacklisted merchant OR `amount > 10× avg` |

Flagged transactions are written to `fraud_alerts` with `rule_ts` and `version` metadata.

#### 2.5 — SCD Type 2 for Customer Risk Profile

- **Load:** Keep latest records
- **Detect:** Initial vs. incremental load
- **Expire Old:** Deactivate changed records (set `is_active = false`, stamp `end_date`)
- **Insert New:** Add updated active records

### Final Outcome
- PII-secured and cleaned data ready for safe analytics
- Unified transaction layer across all payment channels
- Fraud features & rule-based alerts for near-real-time detection
- Historical customer risk tracking using SCD Type 2

---

## 🥇 Gold Layer

### Objective
- Deliver **business-ready, aggregated datasets** for regulatory reporting, risk monitoring, and financial compliance
- Enable automated SAR reporting, daily risk insights, and Basel III calculations
- Provide **highly curated, audit-ready outputs** for decision-making

### Tasks Performed

#### 3.1 — SAR Report Feed (Suspicious Activity Report)

| Attribute | Detail |
|-----------|--------|
| **Scope** | All transactions > ₹10L per customer per day + all fraud-flagged transactions |
| **Columns** | `report_date`, `masked_txn_id`, `customer_token`, `txn_amount`, `txn_channel`, `fraud_rules`, `risk_rating`, `reporting_branch` |
| **Privacy** | Strictly no PII — only masked/tokenized data |
| **SLA** | Refreshed daily by **06:50 AM** for RBI compliance reporting |

#### 3.2 — Daily Risk Metrics Dashboard Table

| Attribute | Detail |
|-----------|--------|
| **Metrics** | `total_txn_count`, `total_value`, `fraud_count`, `fraud_value`, `fraud_rate%` |
| **Channel Split** | Card, UPI, NEFT/RTGS transaction counts |
| **Insights** | Top 5 risky merchant categories by fraud rate |
| **Optimization** | Partitioned by `report_date`, Z-ORDERed by `channel` |
| **SLA** | Ready by **07:00 AM** for daily risk briefing |

#### 3.3 — Basel III Capital Adequacy Calculation

| Component | Formula / Value |
|-----------|----------------|
| **EAD** (Exposure at Default) | Outstanding loan balance per customer |
| **LGD** (Loss Given Default) | 45% (unsecured), 25% (secured) |
| **PD** (Probability of Default) | LOW = 0.5%, MEDIUM = 3%, HIGH = 12% |
| **RWA** (Risk Weighted Assets) | `EAD × LGD × PD × 12.5` (aggregated) |
| **CAR** (Capital Adequacy Ratio) | `(Tier1 + Tier2) / RWA × 100` |
| **Alert Threshold** | CAR < **11.5%** triggers RBI alert |

### Final Outcome
- Automated SAR reports generated for suspicious transactions
- Daily risk metrics table enabling monitoring and decision-making
- Basel III capital adequacy calculations for regulatory compliance

---

## ⚙️ Orchestration Workflow

The entire pipeline is orchestrated as a Databricks Workflow DAG. All Bronze ingestion tasks run in parallel, followed by sequential Silver and Gold processing:

```
[bronze_card_data_ingestion]    ─┐
[bronze_customers_ingestion]    ─┤
[bronze_merchants_ingestion]    ─┼─►  [bronze_abc_checks]
[bronze_neft_rtgs_ingestion]    ─┤
[bronze_upi_data_ingestion]     ─┘
                                         │
                                         ▼
                               [silver_pii_masking]
                                         │
                                         ▼
                               [silver_unification]
                                         │
                          ┌──────────────┴──────────────┐
                          ▼                             ▼
             [silver_fraud_features]     [silver_scd2_customer_risk]
                          │
                          ▼
             [silver_fraud_flagging]
                          │
              ┌───────────┼──────────────┐
              ▼           ▼              ▼
    [gold_sar_report] [gold_daily_   [gold_basel3_
                       risk_metrics]  capital_adequacy]
```

**Observed run times (Databricks Cluster 1):**

| Job | Duration |
|-----|----------|
| Bronze ingestion (each) | ~1 min 10s – 1 min 28s |
| Bronze ABC checks | ~35s |
| Silver PII masking | ~51s |
| Silver unification | ~49s |
| Silver fraud features | ~57s |
| Silver fraud flagging | ~51s |
| Silver SCD2 customer risk | ~37s |
| Gold SAR report | ~49s |
| Gold daily risk metrics | ~59s |
| Gold Basel III capital adequacy | ~37s |

---

## 📊 Dashboard Reports

All dashboards are served via **Databricks Dashboard** from the Gold layer tables.

### Transactions Overview

Key metrics surfaced on the dashboard:

| KPI | Value |
|-----|-------|
| Total Transactions | **17K** |
| Total Transaction Value (INR) | **₹5.45B** |
| Fraud Flagged Count | **2.23K** |
| Fraud Flagged Value (INR) | **₹5.23B** |
| Overall Fraud Rate (%) | **13.12%** |

The "Fraud Transaction Count by Channel Over Time" chart shows daily fraud counts split between **CARD** and **NEFT_RTGS** channels from Jan–Jun 2024.

### Total vs Fraud Transaction Count

A dual time-series chart (same Y-axis scale) plots:
- **Total transaction count** (blue) — fluctuating between 75–140 daily
- **Fraud flagged count** (orange) — consistently lower, tracking proportionally

### Fraud Rate % Trend by Channel (Jan–Jun 2024)

| Channel | Avg Fraud Rate |
|---------|---------------|
| NEFT/RTGS | ~92–96% (high-value, fewer transactions) |
| Card | ~3.5–4.3% |
| UPI | ~0% (near-zero flagged) |

---

## 📦 Key Deliverables

**Bronze Layer Tables:**
- `card_txn_bronze`
- `upi_txn_bronze`
- `neft_rtgs_bronze` (XML parsed)
- `abc_audit_log`

**Silver Layer Tables:**
- `unified_transactions`
- `transaction_features`
- `fraud_alerts`
- `dim_customer_risk` (SCD Type 2)

**Gold Layer Tables:**
- `sar_report_feed`
- `daily_risk_metrics`
- `capital_adequacy_summary`

**Supporting Artifacts:**
- PII masking pipeline with tokenization vault table (row-level security applied)
- ABC check results log per batch run with pass/fail status and variance
- Data lineage document: `Source → Bronze → Silver masking → Silver unification → Gold SAR` (for RBI audit)

---

## 🔲 Scope

### In Scope
- Building the Medallion architecture (Bronze, Silver, Gold layers)
- Masking specific PII fields (PAN, Aadhaar numbers, card numbers, etc.)
- Implementing Audit-Balance-Control (ABC) checks
- Creating rules-based fraud flags and automating the daily SAR report

### Out of Scope
- Training a predictive Machine Learning model (project focused on rules-based flagging and feature engineering only)
- Fixing the core banking system's raw data generation

---

*Built on Databricks · Delta Lake · PySpark · Databricks Workflows*
