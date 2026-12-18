from datetime import date, datetime

import pytest

from transforms.quality import (
    ERROR, FAIL, PASS, WARN,
    CheckResult, DataQualityError,
    check_accepted_values, check_max_rate, check_not_null, check_referential,
    check_row_count_match, check_unique, enforce_quality_gate, results_to_audit_df,
)


@pytest.fixture
def claims(spark):
    return spark.createDataFrame(
        [(1, 10, "PAID", 100.0), (2, 10, "SUBMITTED", None), (2, 99, "LOST", 50.0)],
        ["claim_id", "policy_id", "claim_status", "claim_amount"],
    )


@pytest.fixture
def policies(spark):
    return spark.createDataFrame([(10,), (11,)], ["policy_id"])


def test_not_null_counts_nulls(claims):
    r = check_not_null(claims, "fact_claims", "claim_amount")
    assert r.status == FAIL and r.failed_rows == 1 and r.total_rows == 3


def test_unique_counts_all_duplicate_rows(claims):
    r = check_unique(claims, "fact_claims", ["claim_id"])
    assert r.status == FAIL and r.failed_rows == 2  # both rows with claim_id 2


def test_unique_passes_on_clean_keys(policies):
    assert check_unique(policies, "dim_policy", ["policy_id"]).status == PASS


def test_referential_finds_orphans(claims, policies):
    r = check_referential(claims, "fact_claims", "policy_id", policies, "policy_id")
    assert r.status == FAIL and r.failed_rows == 1  # policy 99 doesn't exist


def test_accepted_values(claims):
    r = check_accepted_values(claims, "fact_claims", "claim_status", ["PAID", "SUBMITTED"])
    assert r.failed_rows == 1  # "LOST"


def test_max_rate_respects_threshold(spark):
    df = spark.createDataFrame([(True,), (False,), (False,), (False,)], ["is_email_missing"])
    assert check_max_rate(df, "t", "is_email_missing", max_rate=0.30).status == PASS
    over = check_max_rate(df, "t", "is_email_missing", max_rate=0.10)
    assert over.status == FAIL and over.severity == WARN


def test_row_count_match():
    assert check_row_count_match("claims", 230, 230).status == PASS
    assert check_row_count_match("claims", 230, 228).failed_rows == 2


def test_gate_raises_only_for_error_failures():
    warn_only = [CheckResult("t", "c", WARN, FAIL, 5, 100)]
    enforce_quality_gate(warn_only)  # must not raise

    with pytest.raises(DataQualityError, match="fact_claims.unique"):
        enforce_quality_gate([CheckResult("fact_claims", "unique:claim_id", ERROR, FAIL, 2, 3)])


def test_audit_dataframe(spark):
    results = [CheckResult("fact_claims", "unique:claim_id", ERROR, PASS, 0, 3)]
    audit = results_to_audit_df(spark, results, "batch-1", datetime(2026, 12, 18, 12, 0))
    row = audit.collect()[0]
    assert row["batch_id"] == "batch-1" and row["status"] == PASS
    assert row["failure_rate"] == 0.0
