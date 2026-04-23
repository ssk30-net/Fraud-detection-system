# =============================================================================
# src/schemas.py
# All Spark StructType schema definitions for the Fraud Detection Pipeline
# Import in any notebook:
#   from schemas import USER_SCHEMA, TRANSACTION_SCHEMA
# =============================================================================

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
    BooleanType, TimestampType, DateType, LongType
)

# ─────────────────────────────────────────────
# USER REFERENCE SCHEMA
# Written by: 01_data_generation
# Read by:    02_stream_ingestion (static join)
# ─────────────────────────────────────────────

USER_SCHEMA = StructType([
    StructField("user_id",                  StringType(),    True),
    StructField("user_name",                StringType(),    True),
    StructField("age",                      IntegerType(),   True),
    StructField("account_created_at",       TimestampType(), True),
    StructField("home_city",                StringType(),    True),
    StructField("home_country",             StringType(),    True),
    StructField("avg_transaction_amount",   DoubleType(),    True),
    StructField("avg_transactions_per_day", IntegerType(),   True),
    StructField("last_login_device",        StringType(),    True),
    StructField("risk_score",               DoubleType(),    True),
])

# ─────────────────────────────────────────────
# RAW TRANSACTION SCHEMA
# Written by: 01_data_generation
# Read by:    02_stream_ingestion
# ─────────────────────────────────────────────

RAW_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",        StringType(),    True),
    StructField("user_id",               StringType(),    True),
    StructField("transaction_timestamp", TimestampType(), True),
    StructField("amount",                DoubleType(),    True),
    StructField("currency",              StringType(),    True),
    StructField("merchant_id",           StringType(),    True),
    StructField("merchant_category",     StringType(),    True),
    StructField("transaction_type",      StringType(),    True),
    StructField("payment_method",        StringType(),    True),
    StructField("device_id",             StringType(),    True),
    StructField("ip_address",            StringType(),    True),
    StructField("city",                  StringType(),    True),
    StructField("country",               StringType(),    True),
    StructField("is_international",      BooleanType(),   True),
    StructField("device_type",           StringType(),    True),
    StructField("user_agent",            StringType(),    True),
    StructField("transaction_status",    StringType(),    True),
    StructField("ingestion_time",        TimestampType(), True),
    StructField("fraud_type",            StringType(),    True),
    StructField("batch_id",              IntegerType(),   True),
])

# ─────────────────────────────────────────────
# BRONZE TRANSACTION SCHEMA
# Written by: 02_stream_ingestion
# Read by:    03_bronze_to_silver
# Extends RAW_TRANSACTION_SCHEMA with enrichment columns
# ─────────────────────────────────────────────

BRONZE_TRANSACTION_SCHEMA = StructType(
    RAW_TRANSACTION_SCHEMA.fields + [
        # User enrichment (from stream-static join)
        StructField("home_city",                StringType(),    True),
        StructField("home_country",             StringType(),    True),
        StructField("avg_transaction_amount",   DoubleType(),    True),
        StructField("avg_transactions_per_day", IntegerType(),   True),
        StructField("risk_score",               DoubleType(),    True),
        StructField("age",                      IntegerType(),   True),
        StructField("account_created_at",       TimestampType(), True),
        # Derived columns
        StructField("amount_vs_avg_ratio",      DoubleType(),    True),
        StructField("is_home_city",             BooleanType(),   True),
        StructField("account_age_days",         IntegerType(),   True),
        # Ingestion metadata
        StructField("ingested_at",              TimestampType(), True),
        StructField("ingestion_date",           DateType(),      True),
        StructField("source_table",             StringType(),    True),
        StructField("pipeline_version",         StringType(),    True),
    ]
)

# ─────────────────────────────────────────────
# SILVER TRANSACTION SCHEMA
# Written by: 03_bronze_to_silver
# Read by:    04_fraud_detection
# Extends BRONZE with cleaning + feature columns
# ─────────────────────────────────────────────

SILVER_TRANSACTION_SCHEMA = StructType(
    BRONZE_TRANSACTION_SCHEMA.fields + [
        # Standardised columns
        StructField("country_std",              StringType(),    True),
        # Time features
        StructField("txn_hour",                 IntegerType(),   True),
        StructField("txn_day_of_week",          IntegerType(),   True),
        StructField("txn_month",                IntegerType(),   True),
        StructField("is_weekend",               BooleanType(),   True),
        StructField("is_night_txn",             BooleanType(),   True),
        # Amount features
        StructField("amount_bucket",            StringType(),    True),
        StructField("is_high_value",            BooleanType(),   True),
        StructField("is_amount_spike",          BooleanType(),   True),
        # Geo features
        StructField("is_geo_anomaly",           BooleanType(),   True),
        # Account features
        StructField("is_new_account",           BooleanType(),   True),
        StructField("is_high_risk_user",        BooleanType(),   True),
        # Composite
        StructField("risk_indicator_count",     IntegerType(),   True),
        # Silver metadata
        StructField("silver_processed_at",      TimestampType(), True),
        StructField("silver_version",           StringType(),    True),
    ]
)

# ─────────────────────────────────────────────
# GOLD SCORED TRANSACTION SCHEMA
# Written by: 04_fraud_detection
# Read by:    05_gold_analytics
# Extends SILVER with fraud detection output
# ─────────────────────────────────────────────

GOLD_SCORED_SCHEMA = StructType(
    SILVER_TRANSACTION_SCHEMA.fields + [
        # Rule engine output (one boolean per rule)
        StructField("rule_r1_high_amount_spike",      BooleanType(), True),
        StructField("rule_r2_location_anomaly",       BooleanType(), True),
        StructField("rule_r3_burst_activity",         BooleanType(), True),
        StructField("rule_r4_night_transaction",      BooleanType(), True),
        StructField("rule_r5_new_account_high_value", BooleanType(), True),
        StructField("rule_r6_velocity_risk",          BooleanType(), True),
        StructField("rules_fired_count",              IntegerType(), True),
        # Scoring
        StructField("fraud_score",                    DoubleType(),  True),
        # Labels
        StructField("fraud_label",                    StringType(),  True),
        StructField("confidence_tier",                StringType(),  True),
        StructField("is_fraud_flagged",               BooleanType(), True),
        # Explainability
        StructField("fraud_reasons",                  StringType(),  True),
        # Detection metadata
        StructField("detection_timestamp",            TimestampType(), True),
        StructField("detection_version",              StringType(),  True),
        StructField("detection_model",                StringType(),  True),
    ]
)

# ─────────────────────────────────────────────
# RULE PERFORMANCE ANALYTICS SCHEMA
# Written by: 05_gold_analytics
# ─────────────────────────────────────────────

RULE_PERFORMANCE_SCHEMA = StructType([
    StructField("rule_name",                StringType(),  True),
    StructField("fired_count",              IntegerType(), True),
    StructField("true_positive",            IntegerType(), True),
    StructField("false_positive",           IntegerType(), True),
    StructField("precision_pct",            DoubleType(),  True),
    StructField("avg_score_when_fired",     DoubleType(),  True),
    StructField("avg_score_when_not_fired", DoubleType(),  True),
])

# ─────────────────────────────────────────────
# PIPELINE LINEAGE SCHEMA
# Written by: 05_gold_analytics
# ─────────────────────────────────────────────

PIPELINE_LINEAGE_SCHEMA = StructType([
    StructField("notebook",       StringType(),  True),
    StructField("table_name",     StringType(),  True),
    StructField("layer",          StringType(),  True),
    StructField("row_count",      LongType(),    True),
    StructField("retention_pct",  DoubleType(),  True),
    StructField("drop_pct",       DoubleType(),  True),
])