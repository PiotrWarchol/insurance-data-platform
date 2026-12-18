"""
Bronze -> silver transformations.

Bronze is an append-only change log: the same claim can appear several times
(one row per change), and a re-run after a failure can duplicate rows.
Silver holds exactly ONE current row per primary key, cleaned and standardized.

Every function here takes a DataFrame and returns a DataFrame, with no reads or
writes. That keeps the logic easy to unit test locally and reuse in Glue.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PRIMARY_KEYS = {
    "agents": ["agent_id"],
    "policyholders": ["policyholder_id"],
    "policies": ["policy_id"],
    "premium_payments": ["payment_id"],
    "claims": ["claim_id"],
}

AUDIT_COLUMNS = ["_batch_id", "_ingested_at", "_source_table"]

US_STATES = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL",
    "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE",
    "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD",
    "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
]

EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def latest_per_key(df: DataFrame, key_cols: list[str]) -> DataFrame:
    """
    Keep only the newest version of each row.

    Newest = highest updated_at. If two versions share the same updated_at
    (a duplicate from re-running ingestion), the later _ingested_at wins.
    """
    window = Window.partitionBy(*key_cols).orderBy(
        F.col("updated_at").desc(), F.col("_ingested_at").desc()
    )
    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def clean_policyholders(df: DataFrame) -> DataFrame:
    """Standardize names, emails, and states, and flag data-quality problems."""
    email = F.lower(F.trim(F.col("email")))
    state = F.upper(F.trim(F.col("state")))
    return (
        df.withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        # Invalid or missing emails become NULL rather than bad values.
        .withColumn("email", F.when(email.rlike(EMAIL_PATTERN), email))
        .withColumn("state", state)
        .withColumn("is_email_missing", F.col("email").isNull())
        .withColumn("is_state_valid", F.col("state").isin(US_STATES))
    )


def clean_agents(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
    )


CLEANERS = {
    "policyholders": clean_policyholders,
    "agents": clean_agents,
}


def to_silver(bronze_df: DataFrame, table: str) -> DataFrame:
    """Full bronze -> silver step for one table."""
    if table not in PRIMARY_KEYS:
        raise ValueError(f"Unknown table: {table}")

    df = latest_per_key(bronze_df, PRIMARY_KEYS[table])
    cleaner = CLEANERS.get(table)
    if cleaner:
        df = cleaner(df)

    return df.drop(*AUDIT_COLUMNS).withColumn("_silver_loaded_at", F.current_timestamp())
