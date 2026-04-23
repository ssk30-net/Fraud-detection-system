# =============================================================================
# src/utils.py
# Shared utility functions for the Fraud Detection Pipeline
# Used across all 5 notebooks
# =============================================================================

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from datetime import datetime


# ─────────────────────────────────────────────
# TABLE UTILITIES
# ─────────────────────────────────────────────

def save_table(
    df: DataFrame,
    table_name: str,
    mode: str = "overwrite",
    description: str = ""
) -> DataFrame:
    """
    Saves a DataFrame as a managed Delta table.
    Drops the existing table first to avoid schema conflicts.
    Returns the saved table as a DataFrame for chaining.

    Usage:
        result = save_table(df, "fraud_detection.my_table", description="My Table")
    """
    spark = df.sparkSession
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    (
        df.write
          .format("delta")
          .mode(mode)
          .option("overwriteSchema", "true")
          .saveAsTable(table_name)
    )
    count = spark.table(table_name).count()
    label = description or table_name
    print(f"  ✅ {label:50s} → {table_name}  ({count:,} rows)")
    return spark.table(table_name)


def append_table(df: DataFrame, table_name: str) -> None:
    """
    Appends a DataFrame to an existing managed Delta table.
    Used in notebook 02 for batch-by-batch ingestion.

    Usage:
        append_table(batch_df, "fraud_detection.bronze_transactions")
    """
    (
        df.write
          .format("delta")
          .mode("append")
          .option("mergeSchema", "true")
          .saveAsTable(table_name)
    )


def safe_count(spark: SparkSession, table_name: str) -> int:
    """
    Returns row count for a table, or 0 if the table doesn't exist.
    Used in pipeline lineage reporting.

    Usage:
        n = safe_count(spark, "fraud_detection.silver_transactions")
    """
    try:
        return spark.table(table_name).count()
    except Exception:
        return 0


def table_exists(spark: SparkSession, table_name: str) -> bool:
    """
    Returns True if a managed table exists in the metastore.

    Usage:
        if table_exists(spark, "fraud_detection.bronze_transactions"):
            ...
    """
    try:
        spark.table(table_name)
        return True
    except Exception:
        return False


def verify_source(spark: SparkSession, table_name: str, notebook: str) -> int:
    """
    Verifies a prerequisite table exists and prints a confirmation.
    Raises a clear error if the table is missing.

    Usage:
        count = verify_source(spark, BRONZE_TABLE, "03_bronze_to_silver")
    """
    if not table_exists(spark, table_name):
        raise RuntimeError(
            f"\n❌ Required table '{table_name}' not found.\n"
            f"   Please run the prerequisite notebook before {notebook}."
        )
    count = spark.table(table_name).count()
    print(f"  ✅ Source verified: {table_name}  ({count:,} rows)")
    return count


# ─────────────────────────────────────────────
# LOGGING UTILITIES
# ─────────────────────────────────────────────

def log_step(step_num: int, name: str, before: int, after: int) -> None:
    """
    Prints a consistent step summary showing row counts and drop rate.

    Usage:
        log_step(2, "Deduplication", before_count, after_count)
    """
    dropped = before - after
    pct     = round(dropped / before * 100, 1) if before > 0 else 0.0
    print(f"\n  ── STEP {step_num}: {name} ──")
    print(f"     Before  : {before:,}")
    print(f"     After   : {after:,}")
    print(f"     Dropped : {dropped:,}  ({pct}%)")


def log_section(title: str) -> None:
    """Prints a visible section header for notebook readability."""
    width = 60
    print(f"\n{'═' * width}")
    print(f"  {title}")
    print(f"{'═' * width}")


def log_null_check(df: DataFrame, columns: list) -> None:
    """
    Prints null counts for a list of columns.

    Usage:
        log_null_check(silver_df, ["transaction_id", "amount", "user_id"])
    """
    print("\n  ── Null Check ──")
    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        status = "✅" if null_count == 0 else "⚠️ "
        print(f"     {status} {col:35s}  nulls = {null_count:,}")


# ─────────────────────────────────────────────
# DATAFRAME UTILITIES
# ─────────────────────────────────────────────

def get_distinct_values(df: DataFrame, column: str) -> list:
    """
    Returns sorted distinct values of a column as a Python list.
    Used for iterating batch_ids and similar patterns.

    Usage:
        batch_ids = get_distinct_values(df, "batch_id")
    """
    return [
        row[column]
        for row in (
            df.select(column)
              .distinct()
              .orderBy(column)
              .collect()
        )
    ]


def show_distribution(df: DataFrame, column: str, label: str = "") -> None:
    """
    Shows value counts and percentage distribution for a column.

    Usage:
        show_distribution(gold_df, "fraud_label", "Fraud Label Distribution")
    """
    title = label or f"{column} distribution"
    print(f"\n  ── {title} ──")
    total = df.count()
    (
        df.groupBy(column)
          .count()
          .withColumn("pct", F.round(F.col("count") / total * 100, 2))
          .orderBy("count", ascending=False)
          .show(truncate=False)
    )


def add_pipeline_metadata(
    df: DataFrame,
    source_table: str,
    version: str = "v1.0"
) -> DataFrame:
    """
    Adds standard pipeline metadata columns to any DataFrame.
    Used consistently across Bronze, Silver, and Gold layers.

    Usage:
        df = add_pipeline_metadata(df, source_table=BRONZE_TABLE)
    """
    return (
        df
        .withColumn("ingested_at",      F.current_timestamp())
        .withColumn("ingestion_date",   F.to_date(F.current_timestamp()))
        .withColumn("source_table",     F.lit(source_table))
        .withColumn("pipeline_version", F.lit(version))
    )


# ─────────────────────────────────────────────
# PIPELINE SUMMARY UTILITY
# ─────────────────────────────────────────────

def print_pipeline_summary(spark: SparkSession, table_counts: dict) -> None:
    """
    Prints a formatted table of all pipeline tables and their row counts.

    Usage:
        print_pipeline_summary(spark, {
            "raw_transactions":   5250,
            "bronze_transactions": 5250,
            ...
        })
    """
    log_section("PIPELINE TABLE SUMMARY")
    print(f"  {'Table':<50} {'Rows':>8}")
    print(f"  {'-'*50} {'-'*8}")
    for table, count in table_counts.items():
        print(f"  {table:<50} {count:>8,}")
    print(f"  {'Generated at':.<50} {str(datetime.now())[:19]}")