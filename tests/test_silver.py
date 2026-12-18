from datetime import datetime

import pytest

from transforms.silver import clean_policyholders, latest_per_key, to_silver

T1 = datetime(2026, 12, 1, 10, 0)
T2 = datetime(2026, 12, 2, 10, 0)
T3 = datetime(2026, 12, 3, 10, 0)

CLAIM_COLS = ["claim_id", "status", "updated_at", "_ingested_at", "_batch_id", "_source_table"]


def test_latest_per_key_keeps_newest_version(spark):
    # One claim moves through three statuses; bronze holds all three versions.
    df = spark.createDataFrame(
        [
            (1, "SUBMITTED", T1, T1, "b1", "claims"),
            (1, "UNDER_REVIEW", T2, T2, "b2", "claims"),
            (1, "APPROVED", T3, T3, "b3", "claims"),
            (2, "SUBMITTED", T1, T1, "b1", "claims"),
        ],
        CLAIM_COLS,
    )

    result = {r["claim_id"]: r["status"] for r in latest_per_key(df, ["claim_id"]).collect()}

    assert result == {1: "APPROVED", 2: "SUBMITTED"}


def test_latest_per_key_removes_reprocessing_duplicates(spark):
    # Same change ingested twice (job re-run): identical updated_at.
    df = spark.createDataFrame(
        [
            (1, "PAID", T2, T2, "b1", "claims"),
            (1, "PAID", T2, T3, "b2", "claims"),
        ],
        CLAIM_COLS,
    )

    result = latest_per_key(df, ["claim_id"]).collect()

    assert len(result) == 1
    assert result[0]["_batch_id"] == "b2"


@pytest.fixture
def messy_policyholders(spark):
    return spark.createDataFrame(
        [
            (1, " Anna", "Nowak ", "Anna.Nowak@Example.com ", "wi"),
            (2, "Ben", "Lee", None, "IL"),
            (3, "Cara", "Diaz", "not-an-email", "ZZ"),
        ],
        ["policyholder_id", "first_name", "last_name", "email", "state"],
    )


def test_clean_policyholders_standardizes_values(messy_policyholders):
    rows = {r["policyholder_id"]: r for r in clean_policyholders(messy_policyholders).collect()}

    assert rows[1]["first_name"] == "Anna"
    assert rows[1]["last_name"] == "Nowak"
    assert rows[1]["email"] == "anna.nowak@example.com"
    assert rows[1]["state"] == "WI"


def test_clean_policyholders_flags_quality_problems(messy_policyholders):
    rows = {r["policyholder_id"]: r for r in clean_policyholders(messy_policyholders).collect()}

    assert rows[1]["is_email_missing"] is False and rows[1]["is_state_valid"] is True
    assert rows[2]["is_email_missing"] is True
    assert rows[3]["email"] is None  # invalid email nulled out
    assert rows[3]["is_email_missing"] is True
    assert rows[3]["is_state_valid"] is False


def test_to_silver_drops_audit_columns_and_dedupes(spark):
    df = spark.createDataFrame(
        [
            (1, "SUBMITTED", T1, T1, "b1", "claims"),
            (1, "PAID", T2, T2, "b2", "claims"),
        ],
        CLAIM_COLS,
    )

    result = to_silver(df, "claims")

    assert result.count() == 1
    assert "_batch_id" not in result.columns
    assert "_source_table" not in result.columns
    assert "_silver_loaded_at" in result.columns


def test_to_silver_rejects_unknown_table(spark):
    df = spark.createDataFrame([(1,)], ["id"])
    with pytest.raises(ValueError):
        to_silver(df, "not_a_table")
