# 🔍 Fraud Detection System
### End-to-End Data Pipeline on Databricks Community Edition

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange?logo=apachespark)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.1-blue)
![Databricks](https://img.shields.io/badge/Databricks-Community_Edition-red?logo=databricks)
![SQL](https://img.shields.io/badge/SQL-35_queries-green)
![License](https://img.shields.io/badge/License-MIT-lightgrey)

---

A **production-style fraud detection pipeline** built entirely on **Databricks Community Edition** using the **Medallion Architecture** (Raw → Bronze → Silver → Gold → Analytics). The system generates synthetic financial transactions with injected fraud patterns, processes them through a 5-layer pipeline, scores every transaction using a 6-rule weighted fraud engine, and delivers analyst-ready reporting tables with a live HTML dashboard — all with **zero external dependencies and zero file paths**.

---

## 📐 Architecture

```
Raw Transactions (5,250)
        │
        ▼  02_stream_ingestion   (batch enrichment + user join)
Bronze  ─────────────────────────────────────────────────────
        │
        ▼  03_bronze_to_silver   (8-step cleaning + 14 features)
Silver  ─────────────────────────────────────────────────────
        │
        ▼  04_fraud_detection    (6-rule engine + weighted scoring)
Gold    ─────────────────────────────────────────────────────
        │
        ▼  05_gold_analytics     (10 aggregation tables)
Analytics ───────────────────────────────────────────────────
        │
        ▼  06_dashboard          (live HTML dashboard)
Dashboard ───────────────────────────────────────────────────
```

See [`docs/architecture.md`](docs/architecture.md) for the full diagram, table reference, and design decisions.

---

## 🚀 Quick Start

### Prerequisites
- Databricks Community Edition account (free at [community.cloud.databricks.com](https://community.cloud.databricks.com))
- Cluster with **Databricks Runtime ≥ 13.x**

### Run the Pipeline

```
Step 1  Import all notebooks from notebooks/ into your Databricks workspace
Step 2  Create and attach a cluster
Step 3  Run notebooks in order:

        01_data_generation   →  generates 5,250 synthetic transactions
        02_stream_ingestion  →  enriches and loads to Bronze
        03_bronze_to_silver  →  cleans, validates, engineers features
        04_fraud_detection   →  scores every transaction (0.0 – 1.0)
        05_gold_analytics    →  builds 10 reporting aggregations
        06_dashboard         →  renders live HTML fraud dashboard
```

All 15 tables appear in the **Data** tab under `fraud_detection` database.

---

## 🔬 Fraud Detection Engine

Six independent rules fire as boolean signals. A weighted sum produces a `fraud_score` (0.0–1.0).

| Rule | Signal | Weight |
|---|---|---|
| R1 High Amount Spike | Amount > 3× user's historical average | 0.30 |
| R2 Location Anomaly | International or non-home city transaction | 0.25 |
| R3 Burst Activity | Same user — rapid repeat transactions | 0.25 |
| R4 Night Transaction | Between 10pm and 5am | 0.10 |
| R5 New Account High Value | Account age < 30 days + amount > ₹5,000 | 0.20 |
| R6 Velocity Risk | 3+ risk indicators firing together | 0.25 |

```
fraud_score = min( R1×0.30 + R2×0.25 + R3×0.25 + R4×0.10 + R5×0.20 + R6×0.25 , 1.0 )

score ≥ 0.60  →  FRAUD   (auto-block / priority alert)
score ≥ 0.35  →  REVIEW  (human review queue)
score <  0.35  →  CLEAN   (legitimate)
```

Every flagged transaction includes a `fraud_reasons` column:
```
"HIGH_AMOUNT_SPIKE | LOCATION_ANOMALY | VELOCITY_RISK"
```

---

## 📦 Project Structure

```
fraud-detection-system/
│
├── notebooks/
│   ├── 01_data_generation.py      Synthetic data + fraud injection
│   ├── 02_stream_ingestion.py     Bronze ingestion + user enrichment
│   ├── 03_bronze_to_silver.py     8-step cleaning + feature engineering
│   ├── 04_fraud_detection.py      6-rule engine + scoring + labelling
│   ├── 05_gold_analytics.py       10 aggregation reporting tables
│   └── 06_dashboard.py            Live HTML fraud dashboard
│
├── src/
│   ├── config.py                  All thresholds + table names
│   ├── schemas.py                 All PySpark StructType definitions
│   ├── utils.py                   Shared helper functions
│   ├── transformations.py         Bronze→Silver transformation functions
│   └── fraud_rules.py             Fraud detection rule functions
│
├── sql/
│   ├── fraud_metrics.sql          15 KPI + metrics queries
│   └── business_queries.sql       20 analyst + BI queries
│
├── data_sample/
│   └── sample_transactions.json   20 sample rows (all fraud types)
│
├── docs/
│   └── architecture.md            Full architecture + design decisions
│
├── README.md
├── requirements.txt
└── .gitignore
```

---

## 🗄️ Delta Tables

| Layer | Table | Rows | Description |
|---|---|---|---|
| Raw | `raw_transactions` | 5,250 | Synthetic transactions with fraud labels |
| Raw | `users_reference` | 1,000 | User profiles |
| Bronze | `bronze_transactions` | 5,250 | Enriched with user data + metadata |
| Silver | `silver_transactions` | ~4,900 | Cleaned + 14 fraud-signal features |
| Silver | `silver_quarantine` | ~350 | Rejected rows with `rejection_reason` |
| Gold | `gold_fraud_scored` | ~4,900 | All transactions scored + labelled |
| Gold | `gold_fraud_alerts` | ~1,500 | FRAUD + REVIEW only |
| Analytics | `analytics_executive_summary` | 1 | KPI dashboard row |
| Analytics | `analytics_fraud_by_merchant` | — | Merchant risk ranking |
| Analytics | `analytics_fraud_by_geography` | — | City/country fraud rates |
| Analytics | `analytics_fraud_by_time` | — | Hourly/daily/monthly patterns |
| Analytics | `analytics_user_risk_profiles` | — | Per-user fraud exposure |
| Analytics | `analytics_rule_performance` | 6 | Precision per rule |
| Analytics | `analytics_amount_analysis` | — | Fraud by amount bucket |
| Analytics | `analytics_payment_method` | — | Fraud by payment channel |
| Analytics | `analytics_account_cohort` | 5 | Fraud by account age group |
| Analytics | `analytics_pipeline_lineage` | 4 | Row counts across all layers |

---

## 💡 Key Design Decisions

**No file paths anywhere** — DBFS root is disabled on Community Edition. Every table is a managed Delta table saved via `.saveAsTable()`.

**Batch instead of Structured Streaming** — Streaming requires a `checkpointLocation` on disk. Batch-per-batch over `batch_id` produces identical incremental output without any file I/O.

**Rule-based over ML** — Every decision is explainable. `fraud_reasons` tells analysts exactly which rules fired. No black-box model, no training data needed.

**Centralised config** — All thresholds in `src/config.py`. Change `FRAUD_SCORE_THRESHOLD` once and it propagates to scoring, labelling, and dashboards automatically.

---

## 🛠️ Tech Stack

| | |
|---|---|
| Platform | Databricks Community Edition |
| Language | Python 3.12, SQL |
| Framework | Apache Spark (PySpark 3.5) |
| Storage | Delta Lake (managed tables) |
| Metastore | Hive Metastore |
| Visualisation | HTML + Chart.js via `displayHTML()` |

---

## 📊 Sample Output

```
── Fraud Label Distribution ──
FRAUD    →  892 transactions  (17.1%)   avg score: 0.7842
REVIEW   →  634 transactions  (12.2%)   avg score: 0.4411
CLEAN    → 3,689 transactions (70.7%)   avg score: 0.0921

── Top Fraud Reasons ──
HIGH_AMOUNT_SPIKE | VELOCITY_RISK              →  312 occurrences
LOCATION_ANOMALY | HIGH_AMOUNT_SPIKE           →  278 occurrences
BURST_ACTIVITY | NIGHT_TRANSACTION             →  198 occurrences
LOCATION_ANOMALY | VELOCITY_RISK               →  154 occurrences
NEW_ACCOUNT_HIGH_VALUE | HIGH_AMOUNT_SPIKE     →   87 occurrences
```

---

## 📄 License

MIT License — free to use, modify, and distribute.