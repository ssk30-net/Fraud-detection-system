# =============================================================================
# src/transformations.py
# All data cleaning, validation, and feature engineering transformations
# for the Bronze → Silver layer (notebook 03_bronze_to_silver)
#
# Each function takes a DataFrame, applies one transformation,
# and returns the transformed DataFrame — pure, composable, testable.
# =============================================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, IntegerType, DoubleType,
    BooleanType, TimestampType, DateType
)
from pyspark.sql.window import Window

from Config import (
    CRITICAL_NULL_COLUMNS,
    NULL_FILL_DEFAULTS,
    SUPPORTED_CURRENCIES,
    AMOUNT_MIN_VALID,
    AMOUNT_MAX_VALID,
    TIMESTAMP_MIN,
    NIGHT_HOUR_START,
    NIGHT_HOUR_END,
    NEW_ACCOUNT_DAYS,
    HIGH_RISK_SCORE_CUTOFF,
    AMOUNT_SPIKE_RATIO,
    AMOUNT_BUCKET_LOW,
    AMOUNT_BUCKET_MEDIUM,
    AMOUNT_BUCKET_HIGH,
)


# ─────────────────────────────────────────────
# STEP 1 — SCHEMA VALIDATION
# ─────────────────────────────────────────────

def cast_schema(df: DataFrame) -> DataFrame:
    """
    Casts every column to its correct type.
    Rows with un-castable values become null (handled in Step 3).

    Usage:
        typed_df = cast_schema(bronze_df)
    """
    return (
        df
        .withColumn("transaction_id",         F.col("transaction_id").cast(StringType()))
        .withColumn("user_id",                F.col("user_id").cast(StringType()))
        .withColumn("transaction_timestamp",  F.col("transaction_timestamp").cast(TimestampType()))
        .withColumn("amount",                 F.col("amount").cast(DoubleType()))
        .withColumn("currency",               F.col("currency").cast(StringType()))
        .withColumn("merchant_id",            F.col("merchant_id").cast(StringType()))
        .withColumn("merchant_category",      F.col("merchant_category").cast(StringType()))
        .withColumn("payment_method",         F.col("payment_method").cast(StringType()))
        .withColumn("device_id",              F.col("device_id").cast(StringType()))
        .withColumn("city",                   F.col("city").cast(StringType()))
        .withColumn("country",                F.col("country").cast(StringType()))
        .withColumn("is_international",       F.col("is_international").cast(BooleanType()))
        .withColumn("fraud_type",             F.col("fraud_type").cast(StringType()))
        .withColumn("batch_id",               F.col("batch_id").cast(IntegerType()))
        .withColumn("risk_score",             F.col("risk_score").cast(DoubleType()))
        .withColumn("avg_transaction_amount", F.col("avg_transaction_amount").cast(DoubleType()))
        .withColumn("amount_vs_avg_ratio",    F.col("amount_vs_avg_ratio").cast(DoubleType()))
        .withColumn("account_age_days",       F.col("account_age_days").cast(IntegerType()))
        .withColumn("ingestion_date",         F.col("ingestion_date").cast(DateType()))
    )


# ─────────────────────────────────────────────
# STEP 2 — DEDUPLICATION
# ─────────────────────────────────────────────

def deduplicate(df: DataFrame) -> DataFrame:
    """
    Two-pass deduplication:
      Pass 1: Drop fully identical rows
      Pass 2: Keep first occurrence per transaction_id (by ingested_at)

    Usage:
        clean_df = deduplicate(typed_df)
    """
    no_exact = df.dropDuplicates()

    window_spec = Window.partitionBy("transaction_id").orderBy("ingested_at")
    return (
        no_exact
        .withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


# ─────────────────────────────────────────────
# STEP 3 — NULL HANDLING
# ─────────────────────────────────────────────

def split_on_critical_nulls(df: DataFrame):
    """
    Splits a DataFrame into (clean_df, quarantine_df) based on
    whether any CRITICAL_NULL_COLUMNS are null.

    Returns:
        tuple(clean_df, quarantine_df)

    Usage:
        clean_df, q_df = split_on_critical_nulls(deduped_df)
    """
    condition = F.lit(False)
    for col in CRITICAL_NULL_COLUMNS:
        condition = condition | F.col(col).isNull()

    tagged   = df.withColumn("_critical_null", condition)
    clean    = tagged.filter(~F.col("_critical_null")).drop("_critical_null")
    quarantine = tagged.filter( F.col("_critical_null")).drop("_critical_null")
    return clean, quarantine


def fill_optional_nulls(df: DataFrame) -> DataFrame:
    """
    Fills optional null columns with safe defaults from config.

    Usage:
        filled_df = fill_optional_nulls(clean_df)
    """
    return df.fillna(NULL_FILL_DEFAULTS)


# ─────────────────────────────────────────────
# STEP 4 — BUSINESS RULE VALIDATION
# ─────────────────────────────────────────────

def tag_validation_failures(df: DataFrame) -> DataFrame:
    """
    Adds a rejection_reason column to rows that violate business rules.
    Rows that pass have rejection_reason = null.

    Usage:
        validated_df = tag_validation_failures(filled_df)
    """
    return df.withColumn(
        "rejection_reason",
        F.when(F.col("amount") <= AMOUNT_MIN_VALID,
               F.lit("amount_zero_or_negative"))
        .when(F.col("amount") > AMOUNT_MAX_VALID,
               F.lit("amount_exceeds_limit"))
        .when(F.col("transaction_timestamp") > F.current_timestamp(),
               F.lit("future_timestamp"))
        .when(F.col("transaction_timestamp") < F.lit(TIMESTAMP_MIN).cast(TimestampType()),
               F.lit("timestamp_too_old"))
        .when(~F.col("currency").isin(SUPPORTED_CURRENCIES),
               F.lit("unsupported_currency"))
        .when(F.col("user_id").isNull() | (F.trim(F.col("user_id")) == ""),
               F.lit("invalid_user_id"))
        .otherwise(F.lit(None).cast(StringType()))
    )


def split_on_validation_failures(df: DataFrame):
    """
    Splits a tagged DataFrame into (valid_df, quarantine_df).
    Expects tag_validation_failures() to have been run first.

    Returns:
        tuple(valid_df, quarantine_df)

    Usage:
        valid_df, q_df = split_on_validation_failures(validated_df)
    """
    quarantine = df.filter( F.col("rejection_reason").isNotNull())
    valid      = df.filter( F.col("rejection_reason").isNull()).drop("rejection_reason")
    return valid, quarantine


# ─────────────────────────────────────────────
# STEP 5 — STANDARDISATION
# ─────────────────────────────────────────────

def standardise(df: DataFrame) -> DataFrame:
    """
    Normalises string columns and rounds monetary values.
    - Trims whitespace
    - Lowercases category/method/type columns
    - Uppercases currency
    - Rounds amounts to 2 decimal places
    - Adds country_std (ISO-style short code)

    Usage:
        std_df = standardise(valid_df)
    """
    return (
        df
        .withColumn("user_id",            F.trim(F.col("user_id")))
        .withColumn("city",               F.trim(F.col("city")))
        .withColumn("country",            F.trim(F.col("country")))
        .withColumn("merchant_category",  F.trim(F.lower(F.col("merchant_category"))))
        .withColumn("payment_method",     F.trim(F.lower(F.col("payment_method"))))
        .withColumn("device_type",        F.trim(F.lower(F.col("device_type"))))
        .withColumn("currency",           F.trim(F.upper(F.col("currency"))))
        .withColumn("fraud_type",         F.trim(F.lower(F.col("fraud_type"))))
        .withColumn(
            "country_std",
            F.when(F.col("country") == "India",         F.lit("IN"))
             .when(F.col("country") == "International", F.lit("INTL"))
             .otherwise(F.col("country"))
        )
        .withColumn("amount",                 F.round(F.col("amount"), 2))
        .withColumn("avg_transaction_amount", F.round(F.col("avg_transaction_amount"), 2))
        .withColumn("amount_vs_avg_ratio",    F.round(F.col("amount_vs_avg_ratio"), 4))
        .withColumn("risk_score",             F.round(F.col("risk_score"), 4))
    )


# ─────────────────────────────────────────────
# STEP 6 — FEATURE ENGINEERING
# ─────────────────────────────────────────────

def engineer_time_features(df: DataFrame) -> DataFrame:
    """
    Extracts time-based features from transaction_timestamp.

    Adds:
        txn_hour, txn_day_of_week, txn_month, is_weekend, is_night_txn

    Usage:
        df = engineer_time_features(df)
    """
    return (
        df
        .withColumn("txn_hour",        F.hour("transaction_timestamp"))
        .withColumn("txn_day_of_week", F.dayofweek("transaction_timestamp"))
        .withColumn("txn_month",       F.month("transaction_timestamp"))
        .withColumn("is_weekend",
            F.dayofweek("transaction_timestamp").isin([1, 7]).cast(BooleanType()))
        .withColumn("is_night_txn",
            (
                (F.hour("transaction_timestamp") >= NIGHT_HOUR_START) |
                (F.hour("transaction_timestamp") <= NIGHT_HOUR_END)
            ).cast(BooleanType()))
    )


def engineer_amount_features(df: DataFrame) -> DataFrame:
    """
    Derives amount-based fraud signal features.

    Adds:
        amount_bucket, is_high_value, is_amount_spike

    Usage:
        df = engineer_amount_features(df)
    """
    return (
        df
        .withColumn(
            "amount_bucket",
            F.when(F.col("amount") <  AMOUNT_BUCKET_LOW,    F.lit("low"))
             .when(F.col("amount") <  AMOUNT_BUCKET_MEDIUM,  F.lit("medium"))
             .when(F.col("amount") <  AMOUNT_BUCKET_HIGH,    F.lit("high"))
             .otherwise(                                      F.lit("very_high"))
        )
        .withColumn("is_high_value",
            (F.col("amount") > AMOUNT_BUCKET_HIGH).cast(BooleanType()))
        .withColumn("is_amount_spike",
            (F.col("amount_vs_avg_ratio") > AMOUNT_SPIKE_RATIO).cast(BooleanType()))
    )


def engineer_geo_features(df: DataFrame) -> DataFrame:
    """
    Derives geography-based fraud signal features.

    Adds:
        is_geo_anomaly

    Usage:
        df = engineer_geo_features(df)
    """
    return df.withColumn(
        "is_geo_anomaly",
        (F.col("is_international") == True).cast(BooleanType())
    )


def engineer_account_features(df: DataFrame) -> DataFrame:
    """
    Derives account-profile-based fraud signal features.

    Adds:
        is_new_account, is_high_risk_user

    Usage:
        df = engineer_account_features(df)
    """
    return (
        df
        .withColumn("is_new_account",
            (F.col("account_age_days") < NEW_ACCOUNT_DAYS).cast(BooleanType()))
        .withColumn("is_high_risk_user",
            (F.col("risk_score") > HIGH_RISK_SCORE_CUTOFF).cast(BooleanType()))
    )


def engineer_composite_features(df: DataFrame) -> DataFrame:
    """
    Computes composite risk_indicator_count — the number of
    individual fraud signals that fired for this transaction (0–6).

    Usage:
        df = engineer_composite_features(df)
    """
    return df.withColumn(
        "risk_indicator_count",
        (F.col("is_high_value")   .cast(IntegerType())) +
        (F.col("is_amount_spike") .cast(IntegerType())) +
        (F.col("is_geo_anomaly")  .cast(IntegerType())) +
        (F.col("is_night_txn")    .cast(IntegerType())) +
        (F.col("is_new_account")  .cast(IntegerType())) +
        (F.col("is_high_risk_user").cast(IntegerType()))
    )


def engineer_all_features(df: DataFrame) -> DataFrame:
    """
    Applies all feature engineering steps in sequence.
    Convenience wrapper — use this in the notebook.

    Usage:
        featured_df = engineer_all_features(standardised_df)
    """
    return (
        df
        .transform(engineer_time_features)
        .transform(engineer_amount_features)
        .transform(engineer_geo_features)
        .transform(engineer_account_features)
        .transform(engineer_composite_features)
    )


# ─────────────────────────────────────────────
# QUARANTINE HELPER
# ─────────────────────────────────────────────

def build_quarantine_table(
    null_quarantine_df: DataFrame,
    rules_quarantine_df: DataFrame
) -> DataFrame:
    """
    Combines null-critical quarantine rows and rule-violation rows
    into a single quarantine DataFrame with quarantine metadata.

    Usage:
        full_quarantine = build_quarantine_table(null_q_df, rules_q_df)
    """
    null_tagged = null_quarantine_df.withColumn(
        "rejection_reason", F.lit("critical_null")
    )
    return (
        null_tagged
        .unionByName(rules_quarantine_df, allowMissingColumns=True)
        .withColumn("quarantined_at", F.current_timestamp())
    )
