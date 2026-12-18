"""
Data-quality checks and an audit trail.

Every check returns a CheckResult. Results are written to an audit table, so
anyone can answer "was yesterday's data good?", and a quality GATE stops the
pipeline if an ERROR-level check fails, so bad data never reaches gold.

Severity:
  ERROR - the data is wrong; stop the pipeline (duplicate keys, orphans, nulls in keys)
  WARN  - suspicious but usable; record it and keep going (e.g. too many missing emails)
"""

from dataclasses import asdict, dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

ERROR, WARN = "ERROR", "WARN"
PASS, FAIL = "PASS", "FAIL"


@dataclass
class CheckResult:
    table_name: str
    check_name: str
    severity: str
    status: str
    failed_rows: int
    total_rows: int
    details: str = ""

    @property
    def failure_rate(self) -> float:
        return self.failed_rows / self.total_rows if self.total_rows else 0.0


class DataQualityError(Exception):
    """Raised by the quality gate when any ERROR-level check fails."""


def _result(table, check, severity, failed, total, details="") -> CheckResult:
    return CheckResult(table, check, severity, PASS if failed == 0 else FAIL, failed, total, details)


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------
def check_not_null(df: DataFrame, table: str, column: str, severity: str = ERROR) -> CheckResult:
    total = df.count()
    failed = df.filter(F.col(column).isNull()).count()
    return _result(table, f"not_null:{column}", severity, failed, total)


def check_unique(df: DataFrame, table: str, key_cols: list[str], severity: str = ERROR) -> CheckResult:
    """Counts rows whose key appears more than once."""
    total = df.count()
    dupes = (
        df.groupBy(*key_cols).count().filter(F.col("count") > 1)
        .agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).first()["n"]
    )
    return _result(table, f"unique:{','.join(key_cols)}", severity, int(dupes), total)


def check_referential(
    child: DataFrame, table: str, fk: str, parent: DataFrame, pk: str, severity: str = ERROR
) -> CheckResult:
    """Every child foreign key must exist in the parent (no orphans)."""
    total = child.count()
    orphans = child.join(parent.select(F.col(pk).alias(fk)), on=fk, how="left_anti").count()
    return _result(table, f"fk:{fk}", severity, orphans, total)


def check_accepted_values(
    df: DataFrame, table: str, column: str, accepted: list, severity: str = ERROR
) -> CheckResult:
    total = df.count()
    bad = df.filter(~F.col(column).isin(accepted) | F.col(column).isNull()).count()
    return _result(table, f"accepted_values:{column}", severity, bad, total)


def check_max_rate(
    df: DataFrame, table: str, flag_column: str, max_rate: float, severity: str = WARN
) -> CheckResult:
    """Fails if the share of rows where flag_column is true exceeds max_rate."""
    total = df.count()
    flagged = df.filter(F.col(flag_column)).count()
    rate = flagged / total if total else 0.0
    status = PASS if rate <= max_rate else FAIL
    return CheckResult(table, f"max_rate:{flag_column}", severity, status, flagged, total,
                       f"rate={rate:.2%} limit={max_rate:.2%}")


def check_row_count_match(table: str, source_count: int, target_count: int,
                          severity: str = ERROR) -> CheckResult:
    """Reconciliation: rows in the source system vs rows that landed in the target."""
    diff = abs(source_count - target_count)
    return _result(table, "row_count_match", severity, diff, source_count,
                   f"source={source_count} target={target_count}")


# ---------------------------------------------------------------------------
# Suite, audit table, and gate
# ---------------------------------------------------------------------------
def run_gold_checks(tables: dict[str, DataFrame]) -> list[CheckResult]:
    """The standard checks for the gold star schema."""
    ph, pol, agent = tables["dim_policyholder"], tables["dim_policy"], tables["dim_agent"]
    claims, premiums = tables["fact_claims"], tables["fact_premiums"]

    return [
        check_unique(ph, "dim_policyholder", ["policyholder_id"]),
        check_unique(pol, "dim_policy", ["policy_id"]),
        check_unique(claims, "fact_claims", ["claim_id"]),
        check_unique(premiums, "fact_premiums", ["payment_id"]),
        check_not_null(claims, "fact_claims", "claim_amount"),
        check_referential(claims, "fact_claims", "policy_id", pol, "policy_id"),
        check_referential(claims, "fact_claims", "policyholder_id", ph, "policyholder_id"),
        check_referential(claims, "fact_claims", "agent_id", agent, "agent_id"),
        check_referential(premiums, "fact_premiums", "policy_id", pol, "policy_id"),
        check_accepted_values(claims, "fact_claims", "claim_status",
                              ["SUBMITTED", "UNDER_REVIEW", "APPROVED", "DENIED", "PAID"]),
        check_max_rate(ph, "dim_policyholder", "is_email_missing", max_rate=0.05),
    ]


AUDIT_SCHEMA = StructType([
    StructField("batch_id", StringType(), False),
    StructField("checked_at", TimestampType(), False),
    StructField("table_name", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("status", StringType(), False),
    StructField("failed_rows", LongType(), False),
    StructField("total_rows", LongType(), False),
    StructField("failure_rate", DoubleType(), False),
    StructField("details", StringType(), True),
])


def results_to_audit_df(spark: SparkSession, results: list[CheckResult],
                        batch_id: str, checked_at: datetime) -> DataFrame:
    rows = [
        (batch_id, checked_at, r.table_name, r.check_name, r.severity, r.status,
         r.failed_rows, r.total_rows, r.failure_rate, r.details)
        for r in results
    ]
    return spark.createDataFrame(rows, AUDIT_SCHEMA)


def enforce_quality_gate(results: list[CheckResult]) -> None:
    """Stop the pipeline if any ERROR-level check failed. WARN failures are only logged."""
    errors = [r for r in results if r.severity == ERROR and r.status == FAIL]
    for r in results:
        if r.status == FAIL:
            print(f"[DQ {r.severity}] {r.table_name}.{r.check_name}: "
                  f"{r.failed_rows}/{r.total_rows} failed {r.details}".rstrip())
    if errors:
        names = ", ".join(f"{r.table_name}.{r.check_name}" for r in errors)
        raise DataQualityError(f"{len(errors)} ERROR check(s) failed: {names}")
