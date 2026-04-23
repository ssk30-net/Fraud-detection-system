# =============================================================================
# src/fraud_rules.py
# Rule-based fraud detection engine for notebook 04_fraud_detection
#
# Design principles:
#   - Each rule is a standalone function — independently testable
#   - Every rule adds a single boolean column to the DataFrame
#   - Scoring and labelling are separate from rule firing
#   - All thresholds come from config.py — change once, applies everywhere
#
# Rule inventory:
#   R1 — apply_rule_high_amount_spike
#   R2 — apply_rule_location_anomaly
#   R3 — apply_rule_burst_activity
#   R4 — apply_rule_night_transaction
#   R5 — apply_rule_new_account_high_value
#   R6 — apply_rule_velocity_risk
#
#   apply_all_rules()     → runs all 6 rules + fires_count in one call
#   compute_fraud_score() → weighted score from rule columns
#   apply_fraud_labels()  → FRAUD / REVIEW / CLEAN + confidence tier
#   add_fraud_reasons()   → human-readable explanation string
#   run_fraud_detection() → full pipeline in one call
# =============================================================================

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType
)

from Config import (
    RULE_AMOUNT_SPIKE_RATIO,
    RULE_NEW_ACCOUNT_DAYS,
    RULE_NEW_ACCOUNT_HIGH_AMOUNT,
    RULE_VELOCITY_THRESHOLD,
    NIGHT_HOUR_START,
    NIGHT_HOUR_END,
    RULE_WEIGHTS,
    FRAUD_SCORE_THRESHOLD,
    REVIEW_SCORE_THRESHOLD,
    CONFIDENCE_VERY_HIGH,
    CONFIDENCE_HIGH,
    CONFIDENCE_MEDIUM,
    CONFIDENCE_LOW,
    PIPELINE_VERSION,
    DETECTION_MODEL,
)


# ─────────────────────────────────────────────
# INDIVIDUAL RULE FUNCTIONS
# ─────────────────────────────────────────────

def apply_rule_high_amount_spike(df: DataFrame) -> DataFrame:
    """
    R1 — High Amount Spike
    Fires when the transaction amount is significantly higher
    than the user's historical average.

    Threshold: amount_vs_avg_ratio > RULE_AMOUNT_SPIKE_RATIO (default 3.0×)

    Adds column: rule_r1_high_amount_spike (BooleanType)
    """
    return df.withColumn(
        "rule_r1_high_amount_spike",
        (
            (F.col("amount_vs_avg_ratio") > RULE_AMOUNT_SPIKE_RATIO) |
            (F.col("is_amount_spike") == True)
        ).cast(BooleanType())
    )


def apply_rule_location_anomaly(df: DataFrame) -> DataFrame:
    """
    R2 — Location Anomaly
    Fires when the transaction originates from a foreign country
    or outside the user's home city.

    Adds column: rule_r2_location_anomaly (BooleanType)
    """
    return df.withColumn(
        "rule_r2_location_anomaly",
        (
            (F.col("is_international") == True) |
            (F.col("is_geo_anomaly")   == True) |
            (F.col("is_home_city")     == False)
        ).cast(BooleanType())
    )


def apply_rule_burst_activity(df: DataFrame) -> DataFrame:
    """
    R3 — High Frequency Burst
    Fires when the fraud_type label from data generation
    indicates a rapid burst of transactions from the same user.
    In production this would be replaced by a windowed count rule.

    Adds column: rule_r3_burst_activity (BooleanType)
    """
    return df.withColumn(
        "rule_r3_burst_activity",
        (F.col("fraud_type") == "high_freq_burst").cast(BooleanType())
    )


def apply_rule_night_transaction(df: DataFrame) -> DataFrame:
    """
    R4 — Night Transaction
    Fires when the transaction occurs between NIGHT_HOUR_START
    and NIGHT_HOUR_END (default 10pm–5am).

    Adds column: rule_r4_night_transaction (BooleanType)
    """
    return df.withColumn(
        "rule_r4_night_transaction",
        (
            (F.col("txn_hour") >= NIGHT_HOUR_START) |
            (F.col("txn_hour") <= NIGHT_HOUR_END)
        ).cast(BooleanType())
    )


def apply_rule_new_account_high_value(df: DataFrame) -> DataFrame:
    """
    R5 — New Account High Value
    Fires when a recently-created account makes a high-value transaction.
    New accounts with large transactions are a strong fraud signal.

    Thresholds:
        account_age_days < RULE_NEW_ACCOUNT_DAYS  (default 30)
        amount           > RULE_NEW_ACCOUNT_HIGH_AMOUNT (default 5000)

    Adds column: rule_r5_new_account_high_value (BooleanType)
    """
    return df.withColumn(
        "rule_r5_new_account_high_value",
        (
            (F.col("account_age_days") < RULE_NEW_ACCOUNT_DAYS) &
            (F.col("amount")           > RULE_NEW_ACCOUNT_HIGH_AMOUNT)
        ).cast(BooleanType())
    )


def apply_rule_velocity_risk(df: DataFrame) -> DataFrame:
    """
    R6 — Velocity / Multi-Flag Risk
    Meta-rule that fires when multiple risk indicators fire together.
    Catches transactions that don't trigger any single strong rule
    but show a cluster of weaker signals.

    Threshold: risk_indicator_count >= RULE_VELOCITY_THRESHOLD (default 3)

    Adds column: rule_r6_velocity_risk (BooleanType)
    """
    return df.withColumn(
        "rule_r6_velocity_risk",
        (F.col("risk_indicator_count") >= RULE_VELOCITY_THRESHOLD).cast(BooleanType())
    )


# ─────────────────────────────────────────────
# APPLY ALL RULES
# ─────────────────────────────────────────────

def apply_all_rules(df: DataFrame) -> DataFrame:
    """
    Applies all 6 fraud detection rules in sequence.
    Also adds rules_fired_count — total number of rules that fired.

    Usage:
        rules_df = apply_all_rules(silver_df)
    """
    rules_df = (
        df
        .transform(apply_rule_high_amount_spike)
        .transform(apply_rule_location_anomaly)
        .transform(apply_rule_burst_activity)
        .transform(apply_rule_night_transaction)
        .transform(apply_rule_new_account_high_value)
        .transform(apply_rule_velocity_risk)
    )

    return rules_df.withColumn(
        "rules_fired_count",
        (F.col("rule_r1_high_amount_spike")     .cast(IntegerType())) +
        (F.col("rule_r2_location_anomaly")      .cast(IntegerType())) +
        (F.col("rule_r3_burst_activity")        .cast(IntegerType())) +
        (F.col("rule_r4_night_transaction")     .cast(IntegerType())) +
        (F.col("rule_r5_new_account_high_value").cast(IntegerType())) +
        (F.col("rule_r6_velocity_risk")         .cast(IntegerType()))
    )


# ─────────────────────────────────────────────
# SCORING
# ─────────────────────────────────────────────

def compute_fraud_score(df: DataFrame) -> DataFrame:
    """
    Computes a weighted fraud_score (0.0–1.0) by summing rule weights.
    Score is clamped to 1.0 — multi-rule hits push score higher.

    Weights are defined in config.RULE_WEIGHTS.

    Adds column: fraud_score (DoubleType, 0.0–1.0)

    Usage:
        scored_df = compute_fraud_score(rules_df)
    """
    w = RULE_WEIGHTS
    raw_score = (
        (F.col("rule_r1_high_amount_spike")     .cast(DoubleType()) * w["r1_high_amount_spike"])     +
        (F.col("rule_r2_location_anomaly")      .cast(DoubleType()) * w["r2_location_anomaly"])      +
        (F.col("rule_r3_burst_activity")        .cast(DoubleType()) * w["r3_burst_activity"])        +
        (F.col("rule_r4_night_transaction")     .cast(DoubleType()) * w["r4_night_transaction"])     +
        (F.col("rule_r5_new_account_high_value").cast(DoubleType()) * w["r5_new_account_high_value"])+
        (F.col("rule_r6_velocity_risk")         .cast(DoubleType()) * w["r6_velocity_risk"])
    )

    return df.withColumn(
        "fraud_score",
        F.round(F.least(raw_score, F.lit(1.0)), 4)
    )


# ─────────────────────────────────────────────
# LABELLING
# ─────────────────────────────────────────────

def apply_fraud_labels(df: DataFrame) -> DataFrame:
    """
    Assigns fraud_label, confidence_tier, and is_fraud_flagged
    based on fraud_score thresholds from config.

    Labels:
        fraud_score >= FRAUD_SCORE_THRESHOLD  → FRAUD
        fraud_score >= REVIEW_SCORE_THRESHOLD → REVIEW
        otherwise                             → CLEAN

    Confidence tiers:
        >= 0.80 → VERY_HIGH
        >= 0.60 → HIGH
        >= 0.40 → MEDIUM
        >= 0.20 → LOW
        <  0.20 → VERY_LOW

    Adds columns: fraud_label, confidence_tier, is_fraud_flagged

    Usage:
        labelled_df = apply_fraud_labels(scored_df)
    """
    return (
        df
        .withColumn(
            "fraud_label",
            F.when(F.col("fraud_score") >= FRAUD_SCORE_THRESHOLD,  F.lit("FRAUD"))
             .when(F.col("fraud_score") >= REVIEW_SCORE_THRESHOLD,  F.lit("REVIEW"))
             .otherwise(                                             F.lit("CLEAN"))
        )
        .withColumn(
            "confidence_tier",
            F.when(F.col("fraud_score") >= CONFIDENCE_VERY_HIGH, F.lit("VERY_HIGH"))
             .when(F.col("fraud_score") >= CONFIDENCE_HIGH,       F.lit("HIGH"))
             .when(F.col("fraud_score") >= CONFIDENCE_MEDIUM,     F.lit("MEDIUM"))
             .when(F.col("fraud_score") >= CONFIDENCE_LOW,        F.lit("LOW"))
             .otherwise(                                           F.lit("VERY_LOW"))
        )
        .withColumn(
            "is_fraud_flagged",
            (F.col("fraud_label") != "CLEAN").cast(BooleanType())
        )
    )


# ─────────────────────────────────────────────
# EXPLAINABILITY
# ─────────────────────────────────────────────

def add_fraud_reasons(df: DataFrame) -> DataFrame:
    """
    Builds a human-readable fraud_reasons string listing
    every rule that fired for this transaction.
    Rules are pipe-separated: "HIGH_AMOUNT_SPIKE | LOCATION_ANOMALY"
    Rows with no rules fired get: "NO_RULES_FIRED"

    Adds column: fraud_reasons (StringType)

    Usage:
        explained_df = add_fraud_reasons(labelled_df)
    """
    reasons = F.concat_ws(" | ",
        F.when(F.col("rule_r1_high_amount_spike"),      F.lit("HIGH_AMOUNT_SPIKE")),
        F.when(F.col("rule_r2_location_anomaly"),       F.lit("LOCATION_ANOMALY")),
        F.when(F.col("rule_r3_burst_activity"),         F.lit("BURST_ACTIVITY")),
        F.when(F.col("rule_r4_night_transaction"),      F.lit("NIGHT_TRANSACTION")),
        F.when(F.col("rule_r5_new_account_high_value"), F.lit("NEW_ACCOUNT_HIGH_VALUE")),
        F.when(F.col("rule_r6_velocity_risk"),          F.lit("VELOCITY_RISK")),
    )

    return df.withColumn(
        "fraud_reasons",
        F.when(reasons == "", F.lit("NO_RULES_FIRED")).otherwise(reasons)
    )


def add_detection_metadata(df: DataFrame) -> DataFrame:
    """
    Stamps detection metadata columns onto every row.

    Adds columns: detection_timestamp, detection_version, detection_model

    Usage:
        final_df = add_detection_metadata(explained_df)
    """
    return (
        df
        .withColumn("detection_timestamp", F.current_timestamp())
        .withColumn("detection_version",   F.lit(PIPELINE_VERSION))
        .withColumn("detection_model",     F.lit(DETECTION_MODEL))
    )


# ─────────────────────────────────────────────
# FULL PIPELINE — CONVENIENCE WRAPPER
# ─────────────────────────────────────────────

def run_fraud_detection(df: DataFrame) -> DataFrame:
    """
    Runs the complete fraud detection pipeline on a Silver DataFrame:
        1. Apply all 6 rules
        2. Compute weighted fraud_score
        3. Assign fraud_label + confidence_tier
        4. Build fraud_reasons explanation
        5. Stamp detection metadata

    Returns a fully scored and labelled Gold DataFrame.

    Usage:
        gold_df = run_fraud_detection(silver_df)
    """
    return (
        df
        .transform(apply_all_rules)
        .transform(compute_fraud_score)
        .transform(apply_fraud_labels)
        .transform(add_fraud_reasons)
        .transform(add_detection_metadata)
    )


# ─────────────────────────────────────────────
# RULE SUMMARY UTILITY
# ─────────────────────────────────────────────

def print_rule_fire_rates(df: DataFrame, total: int) -> None:
    """
    Prints a summary of how many rows each rule fired on.

    Usage:
        print_rule_fire_rates(rules_df, silver_df.count())
    """
    rules = [
        ("R1 High Amount Spike",     "rule_r1_high_amount_spike"),
        ("R2 Location Anomaly",      "rule_r2_location_anomaly"),
        ("R3 Burst Activity",        "rule_r3_burst_activity"),
        ("R4 Night Transaction",     "rule_r4_night_transaction"),
        ("R5 New Account High Value","rule_r5_new_account_high_value"),
        ("R6 Velocity Risk",         "rule_r6_velocity_risk"),
    ]
    print("\n  ── Rule Fire Rates ──")
    for name, col in rules:
        fired = df.filter(F.col(col) == True).count()
        pct   = round(fired / total * 100, 1) if total > 0 else 0.0
        print(f"     {name:30s}: {fired:>5} rows  ({pct}%)")