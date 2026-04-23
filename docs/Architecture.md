# Fraud Detection System — Architecture

## Overview

A production-style fraud detection data pipeline built entirely on **Databricks Community Edition** using the **Medallion Architecture** (Raw → Bronze → Silver → Gold → Analytics). The system ingests synthetic financial transactions, cleans and enriches them, applies a 6-rule fraud detection engine, scores every transaction, and produces analyst-ready reporting tables — all stored as managed **Delta Lake** tables with zero external dependencies.

---

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                    FRAUD DETECTION PIPELINE                         │
│                  Databricks Community Edition                       │
└─────────────────────────────────────────────────────────────────────┘

  ┌──────────────────┐
  │  01_DATA_GEN     │  Synthetic data with injected fraud patterns
  │                  │  1,000 users  |  5,000+ transactions
  │  fraud_type:     │  • normal
  │  • high_amount   │  • high_amount_spike  (5%)
  │  • location      │  • location_anomaly   (3%)
  │  • burst         │  • high_freq_burst    (5%)
  └────────┬─────────┘
           │  spark.createDataFrame()  ──→  saveAsTable()
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  RAW LAYER                                           │
  │  fraud_detection.raw_transactions   ~5,250 rows      │
  │  fraud_detection.users_reference    1,000 rows       │
  └────────┬─────────────────────────────────────────────┘
           │
           │  02_STREAM_INGESTION
           │  • Batch-per-batch ingestion (10 batches)
           │  • Stream-static join with users_reference
           │  • Add: ingested_at, amount_vs_avg_ratio,
           │          is_home_city, account_age_days
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  BRONZE LAYER                                        │
  │  fraud_detection.bronze_transactions  ~5,250 rows    │
  │  Raw + enriched with user profile data               │
  └────────┬─────────────────────────────────────────────┘
           │
           │  03_BRONZE_TO_SILVER  (8 steps)
           │  Step 1: Schema validation & type casting
           │  Step 2: Deduplication (exact + txn_id window)
           │  Step 3: Null handling → quarantine critical nulls
           │  Step 4: Business rule validation
           │  Step 5: String standardisation
           │  Step 6: Feature engineering (14 new columns)
           │  Step 7: Write quarantine table
           │  Step 8: Write silver table
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  SILVER LAYER                                        │
  │  fraud_detection.silver_transactions  clean rows     │
  │  fraud_detection.silver_quarantine    rejected rows  │
  │                                                      │
  │  New features: txn_hour, is_weekend, is_night_txn,   │
  │  amount_bucket, is_amount_spike, is_geo_anomaly,     │
  │  is_new_account, is_high_risk_user,                  │
  │  risk_indicator_count (0–6 composite)                │
  └────────┬─────────────────────────────────────────────┘
           │
           │  04_FRAUD_DETECTION  (Rule Engine)
           │
           │  ┌─────────────────────────────────────┐
           │  │  6-RULE FRAUD DETECTION ENGINE       │
           │  │                                      │
           │  │  R1 High Amount Spike   weight=0.30  │
           │  │  R2 Location Anomaly    weight=0.25  │
           │  │  R3 Burst Activity      weight=0.25  │
           │  │  R4 Night Transaction   weight=0.10  │
           │  │  R5 New Acct High Val   weight=0.20  │
           │  │  R6 Velocity Risk       weight=0.25  │
           │  │                                      │
           │  │  fraud_score = Σ(rule × weight)      │
           │  │  clamped to 0.0 – 1.0                │
           │  │                                      │
           │  │  FRAUD  → score ≥ 0.60               │
           │  │  REVIEW → score ≥ 0.35               │
           │  │  CLEAN  → score <  0.35               │
           │  └─────────────────────────────────────┘
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  GOLD LAYER                                          │
  │  fraud_detection.gold_fraud_scored   ALL transactions│
  │  fraud_detection.gold_fraud_alerts   FRAUD+REVIEW    │
  │                                                      │
  │  Columns: fraud_score, fraud_label, confidence_tier, │
  │  is_fraud_flagged, fraud_reasons (explainability),   │
  │  per-rule boolean columns, detection_timestamp       │
  └────────┬─────────────────────────────────────────────┘
           │
           │  05_GOLD_ANALYTICS  (10 aggregations)
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  ANALYTICS LAYER                                     │
  │                                                      │
  │  analytics_executive_summary                         │
  │  analytics_fraud_by_merchant                         │
  │  analytics_fraud_by_geography                        │
  │  analytics_fraud_by_time                             │
  │  analytics_user_risk_profiles                        │
  │  analytics_rule_performance                          │
  │  analytics_amount_analysis                           │
  │  analytics_payment_method                            │
  │  analytics_account_cohort                            │
  │  analytics_pipeline_lineage                          │
  └──────────────────────────────────────────────────────┘
           │
           ▼
  ┌──────────────────────────────────────────────────────┐
  │  06_DASHBOARD  (HTML dashboard via displayHTML())    │
  │  • KPI Summary Cards                                 │
  │  • Fraud by Merchant Bar Chart                       │
  │  • Fraud by Hour Line Chart                          │
  │  • Rule Performance Table                            │
  │  • Live Alert Queue                                  │
  └──────────────────────────────────────────────────────┘
```

---

## Technology Stack

| Component | Technology |
|---|---|
| Platform | Databricks Community Edition |
| Language | Python 3.12, SQL |
| Processing | Apache Spark (PySpark) |
| Storage | Delta Lake (managed tables) |
| Metastore | Hive Metastore (built-in) |
| Visualisation | HTML + Chart.js (via displayHTML) |

---

## Database & Table Reference

### Raw Layer
| Table | Rows | Description |
|---|---|---|
| `raw_transactions` | ~5,250 | Synthetic transactions with fraud labels |
| `users_reference` | 1,000 | User profiles — static enrichment source |

### Bronze Layer
| Table | Rows | Description |
|---|---|---|
| `bronze_transactions` | ~5,250 | Raw + enriched with user profile, ingestion metadata |

### Silver Layer
| Table | Rows | Description |
|---|---|---|
| `silver_transactions` | ~4,900 | Cleaned, validated, featured transactions |
| `silver_quarantine` | ~350 | Rejected rows with `rejection_reason` |

### Gold Layer
| Table | Rows | Description |
|---|---|---|
| `gold_fraud_scored` | ~4,900 | All transactions scored and labelled |
| `gold_fraud_alerts` | ~1,500 | FRAUD + REVIEW only — analyst-facing |

### Analytics Layer
| Table | Description |
|---|---|
| `analytics_executive_summary` | Single-row KPI dashboard |
| `analytics_fraud_by_merchant` | Fraud rate per merchant and category |
| `analytics_fraud_by_geography` | City/country fraud distribution |
| `analytics_fraud_by_time` | Hourly, daily, monthly patterns |
| `analytics_user_risk_profiles` | Per-user fraud exposure ranking |
| `analytics_rule_performance` | Precision per detection rule |
| `analytics_amount_analysis` | Fraud by transaction amount bucket |
| `analytics_payment_method` | Fraud rate by payment channel |
| `analytics_account_cohort` | Fraud rate by account age group |
| `analytics_pipeline_lineage` | Row counts across all layers |

---

## Fraud Detection Rules

| Rule | Signal | Weight | Threshold |
|---|---|---|---|
| R1 High Amount Spike | `amount > 3× user's historical average` | 0.30 | ratio > 3.0 |
| R2 Location Anomaly | International or non-home city transaction | 0.25 | `is_international = true` |
| R3 Burst Activity | Same user, rapid repeat transactions | 0.25 | `fraud_type = high_freq_burst` |
| R4 Night Transaction | Late-night activity (10pm–5am) | 0.10 | hour ≥ 22 or ≤ 5 |
| R5 New Account High Value | Young account + large transaction | 0.20 | age < 30d AND amount > ₹5,000 |
| R6 Velocity Risk | Multiple risk signals firing together | 0.25 | risk_indicator_count ≥ 3 |

### Scoring Formula
```
fraud_score = min(
    (R1 × 0.30) + (R2 × 0.25) + (R3 × 0.25) +
    (R4 × 0.10) + (R5 × 0.20) + (R6 × 0.25),
    1.0
)
```

### Labels
```
fraud_score ≥ 0.60  →  FRAUD   (block / high priority alert)
fraud_score ≥ 0.35  →  REVIEW  (human review queue)
fraud_score <  0.35  →  CLEAN   (likely legitimate)
```

---

## Key Design Decisions

**Why batch instead of Structured Streaming?**
Databricks Community Edition disables all file system paths including `/tmp/`. Structured Streaming requires a `checkpointLocation` on disk — this is impossible on the free tier. The batch-per-batch approach using `batch_id` produces identical output with no file paths required.

**Why managed Delta tables instead of paths?**
DBFS root is disabled on the free tier. Managed tables (`saveAsTable()`) let Databricks handle storage internally — no path configuration needed, and tables are immediately queryable from any notebook via `spark.table()` or SQL.

**Why a rule-based engine instead of ML?**
Rule-based fraud detection is explainable, auditable, and production-proven. Each flagged transaction comes with a `fraud_reasons` column listing exactly which rules fired — making decisions transparent to analysts, regulators, and customers.

**Why centralise config in `src/config.py`?**
All thresholds (fraud score cutoffs, rule weights, amount limits) live in one file. Tuning the engine requires changing one number in one place — not hunting through 5 notebooks.

---

## How to Run

1. Create a cluster in Databricks Community Edition (any runtime ≥ 13.x)
2. Import all notebooks from `notebooks/` into your workspace
3. Run in order: `01` → `02` → `03` → `04` → `05` → `06`
4. All tables appear in the **Data** tab under `fraud_detection` database
5. Run any query from `sql/` in a `%sql` notebook cell

---

## Project Structure

```
fraud-detection-system/
├── notebooks/
│   ├── 01_data_generation.py      Data generation with fraud injection
│   ├── 02_stream_ingestion.py     Bronze ingestion with enrichment
│   ├── 03_bronze_to_silver.py     Cleaning, validation, feature engineering
│   ├── 04_fraud_detection.py      6-rule engine, scoring, labelling
│   ├── 05_gold_analytics.py       10 aggregation tables
│   └── 06_dashboard.py            HTML dashboard via displayHTML()
├── src/
│   ├── config.py                  All thresholds and table names
│   ├── schemas.py                 All Spark StructType definitions
│   ├── utils.py                   Shared helper functions
│   ├── transformations.py         Bronze→Silver transformation functions
│   └── fraud_rules.py             Fraud detection rule functions
├── sql/
│   ├── fraud_metrics.sql          15 KPI and metrics queries
│   └── business_queries.sql       20 analyst and BI queries
├── data_sample/
│   └── sample_transactions.json   20 sample transactions (all fraud types)
├── docs/
│   └── architecture.md            This document
├── README.md
├── requirements.txt
└── .gitignore
```