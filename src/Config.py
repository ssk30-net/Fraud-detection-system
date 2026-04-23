# =============================================================================
# src/config.py
# Centralised configuration for the Fraud Detection Pipeline
# All notebooks import from here — change once, applies everywhere
# =============================================================================

# ─────────────────────────────────────────────
# DATABASE & TABLE NAMES
# ─────────────────────────────────────────────

DB_NAME = "fraud_detection"

# Raw / Source
RAW_TRANSACTIONS   = f"{DB_NAME}.raw_transactions"
USERS_REFERENCE    = f"{DB_NAME}.users_reference"

# Bronze
BRONZE_TRANSACTIONS = f"{DB_NAME}.bronze_transactions"

# Silver
SILVER_TRANSACTIONS = f"{DB_NAME}.silver_transactions"
SILVER_QUARANTINE   = f"{DB_NAME}.silver_quarantine"

# Gold
GOLD_FRAUD_SCORED  = f"{DB_NAME}.gold_fraud_scored"
GOLD_FRAUD_ALERTS  = f"{DB_NAME}.gold_fraud_alerts"

# Analytics
ANALYTICS_EXECUTIVE  = f"{DB_NAME}.analytics_executive_summary"
ANALYTICS_MERCHANT   = f"{DB_NAME}.analytics_fraud_by_merchant"
ANALYTICS_GEO        = f"{DB_NAME}.analytics_fraud_by_geography"
ANALYTICS_TIME       = f"{DB_NAME}.analytics_fraud_by_time"
ANALYTICS_USER       = f"{DB_NAME}.analytics_user_risk_profiles"
ANALYTICS_RULE       = f"{DB_NAME}.analytics_rule_performance"
ANALYTICS_AMOUNT     = f"{DB_NAME}.analytics_amount_analysis"
ANALYTICS_PAYMENT    = f"{DB_NAME}.analytics_payment_method"
ANALYTICS_COHORT     = f"{DB_NAME}.analytics_account_cohort"
ANALYTICS_LINEAGE    = f"{DB_NAME}.analytics_pipeline_lineage"

# ─────────────────────────────────────────────
# DATA GENERATION CONFIG
# ─────────────────────────────────────────────

NUM_USERS          = 1000
NUM_TRANSACTIONS   = 500       # per batch
NUM_BATCHES        = 10
RANDOM_SEED        = 42

CITIES             = ["Chennai", "Bangalore", "Mumbai", "Delhi", "Hyderabad"]
FRAUD_CITIES       = ["Dubai", "New York", "Singapore"]
PRODUCTS           = ["Laptop", "Phone", "Tablet", "Monitor", "Keyboard"]
MERCHANT_CATEGORIES = ["electronics", "grocery", "travel"]
PAYMENT_METHODS    = ["card", "upi"]
DEVICE_TYPES       = ["mobile", "web"]
CURRENCIES         = ["INR"]

# Fraud injection probabilities
PROB_HIGH_AMOUNT_SPIKE  = 0.05   # 5%  of transactions
PROB_LOCATION_ANOMALY   = 0.03   # 3%  of transactions
PROB_BURST_ACTIVITY     = 0.05   # 5%  triggers a burst of 5 txns

# Transaction amount ranges
NORMAL_AMOUNT_MIN  = 100.0
NORMAL_AMOUNT_MAX  = 5000.0
FRAUD_AMOUNT_MIN   = 10000.0
FRAUD_AMOUNT_MAX   = 50000.0

# User profile ranges
USER_AGE_MIN       = 18
USER_AGE_MAX       = 60
USER_AVG_TXN_MIN   = 500.0
USER_AVG_TXN_MAX   = 5000.0
USER_TXN_PER_DAY_MIN = 1
USER_TXN_PER_DAY_MAX = 10
ACCOUNT_AGE_MIN    = 30          # days
ACCOUNT_AGE_MAX    = 2000        # days

# ─────────────────────────────────────────────
# BRONZE LAYER CONFIG
# ─────────────────────────────────────────────

PIPELINE_VERSION      = "v1.0"
DETECTION_MODEL       = "rule_based_engine"

# ─────────────────────────────────────────────
# SILVER LAYER — CLEANING CONFIG
# ─────────────────────────────────────────────

# Columns that MUST be non-null — row quarantined if any are null
CRITICAL_NULL_COLUMNS = [
    "transaction_id",
    "user_id",
    "amount",
    "transaction_timestamp",
    "merchant_id",
    "currency",
]

# Optional null fill defaults
NULL_FILL_DEFAULTS = {
    "risk_score":               0.5,
    "avg_transaction_amount":   0.0,
    "avg_transactions_per_day": 1,
    "account_age_days":         0,
    "amount_vs_avg_ratio":      1.0,
    "home_city":                "unknown",
    "home_country":             "unknown",
    "is_home_city":             False,
    "device_type":              "unknown",
    "user_agent":               "unknown",
    "ip_address":               "0.0.0.0",
}

# Supported currencies for validation
SUPPORTED_CURRENCIES = ["INR", "USD", "EUR", "GBP", "AED", "SGD"]

# Amount validation thresholds
AMOUNT_MIN_VALID   = 0.0
AMOUNT_MAX_VALID   = 500000.0

# Timestamp validation
TIMESTAMP_MIN      = "2020-01-01"

# ─────────────────────────────────────────────
# SILVER LAYER — FEATURE ENGINEERING CONFIG
# ─────────────────────────────────────────────

NIGHT_HOUR_START        = 22     # 10pm
NIGHT_HOUR_END          = 5      # 5am
NEW_ACCOUNT_DAYS        = 30
HIGH_RISK_SCORE_CUTOFF  = 0.7
AMOUNT_SPIKE_RATIO      = 3.0    # amount > N × user average = spike

AMOUNT_BUCKET_LOW       = 1000
AMOUNT_BUCKET_MEDIUM    = 5000
AMOUNT_BUCKET_HIGH      = 20000
# above HIGH → "very_high"

# ─────────────────────────────────────────────
# FRAUD DETECTION — RULE THRESHOLDS
# ─────────────────────────────────────────────

RULE_AMOUNT_SPIKE_RATIO       = 3.0    # R1
RULE_NEW_ACCOUNT_DAYS         = 30     # R5
RULE_NEW_ACCOUNT_HIGH_AMOUNT  = 5000   # R5
RULE_VELOCITY_THRESHOLD       = 3      # R6: min risk indicators

# ─────────────────────────────────────────────
# FRAUD DETECTION — RULE WEIGHTS
# Weights are intentionally > 1.0 total so
# multi-rule hits push score toward 1.0
# Final score is clamped to 1.0
# ─────────────────────────────────────────────

RULE_WEIGHTS = {
    "r1_high_amount_spike":      0.30,
    "r2_location_anomaly":       0.25,
    "r3_burst_activity":         0.25,
    "r4_night_transaction":      0.10,
    "r5_new_account_high_value": 0.20,
    "r6_velocity_risk":          0.25,
}

# ─────────────────────────────────────────────
# FRAUD DETECTION — SCORING THRESHOLDS
# ─────────────────────────────────────────────

FRAUD_SCORE_THRESHOLD   = 0.60   # >= FRAUD
REVIEW_SCORE_THRESHOLD  = 0.35   # >= REVIEW, < FRAUD
# below REVIEW → CLEAN

CONFIDENCE_VERY_HIGH    = 0.80
CONFIDENCE_HIGH         = 0.60
CONFIDENCE_MEDIUM       = 0.40
CONFIDENCE_LOW          = 0.20
# below LOW → VERY_LOW

# ─────────────────────────────────────────────
# ACCOUNT AGE COHORT BOUNDARIES (days)
# ─────────────────────────────────────────────

COHORT_NEW          = 30
COHORT_EARLY        = 90
COHORT_GROWING      = 180
COHORT_ESTABLISHED  = 365
# above ESTABLISHED → "mature"