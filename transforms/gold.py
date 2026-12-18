r"""
Silver -> gold: a star schema for analytics.

    dim_date  dim_policyholder  dim_agent  dim_policy
         \          |              |          /
          +------ fact_claims / fact_premiums --+

Grain (what ONE row means), the first thing to state about any fact table:
  - fact_claims:   one row per claim, showing its current status
                   (an "accumulating snapshot": the row updates as the claim moves)
  - fact_premiums: one row per premium payment (a "transaction" fact)

Facts carry foreign keys to every dimension, so analysts can slice by date,
product, agent region, or customer state with simple joins.

Rows that point at a policy we can't find get key -1 (the "unknown member")
instead of being silently dropped, so totals still reconcile with the source.

`as_of` is passed in rather than read from the clock, so tests are repeatable.
"""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

UNKNOWN_KEY = -1
OPEN_CLAIM_STATUSES = ["SUBMITTED", "UNDER_REVIEW", "APPROVED"]


def date_key(col):
    """2026-12-18 -> 20261218. Integer date keys are compact and sort naturally."""
    return F.date_format(col, "yyyyMMdd").cast("int")


# ---------------------------------------------------------------------------
# Dimensions
# ---------------------------------------------------------------------------
def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    """One row per calendar day between start and end (inclusive)."""
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start.isoformat()}', DATE'{end.isoformat()}', "
        f"INTERVAL 1 DAY)) AS date"
    )
    return days.select(
        date_key(F.col("date")).alias("date_key"),
        F.col("date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),  # 1 = Sunday, 7 = Saturday
    )


def build_dim_policyholder(policyholders: DataFrame, as_of: date) -> DataFrame:
    age = F.floor(F.months_between(F.lit(as_of), F.col("date_of_birth")) / 12).cast("int")
    return policyholders.select(
        F.col("policyholder_id"),
        F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
        F.col("date_of_birth"),
        age.alias("age"),
        F.when(age < 30, "Under 30")
        .when(age < 45, "30-44")
        .when(age < 60, "45-59")
        .otherwise("60+")
        .alias("age_band"),
        F.col("city"),
        F.col("state"),
        F.col("is_email_missing"),
        F.col("is_state_valid"),
    )


def build_dim_agent(agents: DataFrame, as_of: date) -> DataFrame:
    return agents.select(
        F.col("agent_id"),
        F.concat_ws(" ", "first_name", "last_name").alias("agent_name"),
        F.col("region"),
        F.col("hire_date"),
        F.floor(F.months_between(F.lit(as_of), F.col("hire_date")) / 12).cast("int").alias("tenure_years"),
    )


def build_dim_policy(policies: DataFrame) -> DataFrame:
    return policies.select(
        F.col("policy_id"),
        F.col("policy_number"),
        F.col("product_type"),
        F.when(F.col("product_type") == "DISABILITY_INCOME", "DISABILITY")
        .otherwise("LIFE")
        .alias("product_line"),
        F.col("face_amount"),
        F.when(F.col("face_amount") < 250_000, "Under 250K")
        .when(F.col("face_amount") < 1_000_000, "250K-1M")
        .otherwise("1M+")
        .alias("face_amount_band"),
        F.col("annual_premium"),
        F.col("issue_date"),
        date_key(F.col("issue_date")).alias("issue_date_key"),
        F.col("status").alias("policy_status"),
    )


# ---------------------------------------------------------------------------
# Facts
# ---------------------------------------------------------------------------
def _policy_lookup(policies: DataFrame) -> DataFrame:
    """policy_id -> policyholder_id, agent_id, so facts can join every dimension."""
    return policies.select("policy_id", "policyholder_id", "agent_id")


def build_fact_claims(claims: DataFrame, policies: DataFrame, as_of: date) -> DataFrame:
    is_open = F.col("status").isin(OPEN_CLAIM_STATUSES)
    return (
        claims.join(_policy_lookup(policies), on="policy_id", how="left")
        .select(
            F.col("claim_id"),
            F.col("claim_number"),
            F.col("policy_id"),
            F.coalesce("policyholder_id", F.lit(UNKNOWN_KEY)).alias("policyholder_id"),
            F.coalesce("agent_id", F.lit(UNKNOWN_KEY)).alias("agent_id"),
            date_key(F.col("claim_date")).alias("claim_date_key"),
            F.col("claim_type"),
            F.col("status").alias("claim_status"),
            F.col("claim_amount"),
            F.col("approved_amount"),
            F.round(F.col("approved_amount") / F.col("claim_amount"), 4).alias("payout_ratio"),
            is_open.alias("is_open"),
            F.when(is_open, F.datediff(F.lit(as_of), F.col("claim_date"))).alias("days_open"),
        )
    )


def build_fact_premiums(payments: DataFrame, policies: DataFrame) -> DataFrame:
    return (
        payments.join(_policy_lookup(policies), on="policy_id", how="left")
        .select(
            F.col("payment_id"),
            F.col("policy_id"),
            F.coalesce("policyholder_id", F.lit(UNKNOWN_KEY)).alias("policyholder_id"),
            F.coalesce("agent_id", F.lit(UNKNOWN_KEY)).alias("agent_id"),
            date_key(F.col("payment_date")).alias("payment_date_key"),
            F.col("amount").alias("premium_amount"),
            F.col("payment_method"),
        )
    )
