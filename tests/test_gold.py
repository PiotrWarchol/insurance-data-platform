from datetime import date
from decimal import Decimal

import pytest

from transforms.gold import (
    UNKNOWN_KEY,
    build_dim_date,
    build_dim_policy,
    build_dim_policyholder,
    build_fact_claims,
    build_fact_premiums,
)

AS_OF = date(2026, 12, 18)


@pytest.fixture
def policies(spark):
    return spark.createDataFrame(
        [
            (10, "POL-00000010", 1, 100, "TERM_LIFE", Decimal("500000.00"), Decimal("900.00"),
             date(2020, 5, 1), "ACTIVE"),
            (11, "POL-00000011", 2, 101, "DISABILITY_INCOME", Decimal("60000.00"), Decimal("1200.00"),
             date(2022, 1, 15), "ACTIVE"),
        ],
        ["policy_id", "policy_number", "policyholder_id", "agent_id", "product_type",
         "face_amount", "annual_premium", "issue_date", "status"],
    )


# --- dim_date ---------------------------------------------------------------
def test_dim_date_has_one_row_per_day(spark):
    dim = build_dim_date(spark, date(2026, 12, 1), date(2026, 12, 31))
    assert dim.count() == 31
    assert dim.select("date_key").distinct().count() == 31


def test_dim_date_attributes(spark):
    rows = {r["date_key"]: r for r in build_dim_date(spark, date(2026, 12, 18), date(2026, 12, 19)).collect()}
    friday, saturday = rows[20261218], rows[20261219]
    assert friday["day_name"] == "Friday" and friday["is_weekend"] is False
    assert saturday["is_weekend"] is True
    assert friday["quarter"] == 4 and friday["month_name"] == "December"


# --- dimensions -------------------------------------------------------------
def test_dim_policy_derives_product_line_and_band(policies):
    rows = {r["policy_id"]: r for r in build_dim_policy(policies).collect()}
    assert rows[10]["product_line"] == "LIFE"
    assert rows[10]["face_amount_band"] == "250K-1M"
    assert rows[10]["issue_date_key"] == 20200501
    assert rows[11]["product_line"] == "DISABILITY"
    assert rows[11]["face_amount_band"] == "Under 250K"


def test_dim_policyholder_age_and_band(spark):
    df = spark.createDataFrame(
        [
            (1, "Anna", "Nowak", date(1990, 12, 19), "Milwaukee", "WI", False, True),  # turns 36 tomorrow
            (2, "Ben", "Lee", date(1960, 1, 1), "Chicago", "IL", True, True),
        ],
        ["policyholder_id", "first_name", "last_name", "date_of_birth", "city", "state",
         "is_email_missing", "is_state_valid"],
    )
    rows = {r["policyholder_id"]: r for r in build_dim_policyholder(df, AS_OF).collect()}
    assert rows[1]["full_name"] == "Anna Nowak"
    assert rows[1]["age"] == 35 and rows[1]["age_band"] == "30-44"
    assert rows[2]["age"] == 66 and rows[2]["age_band"] == "60+"


# --- facts ------------------------------------------------------------------
@pytest.fixture
def claims(spark):
    return spark.createDataFrame(
        [
            (1, "CLM-1", 10, "DEATH", date(2026, 12, 8), Decimal("500000.00"), None, "UNDER_REVIEW"),
            (2, "CLM-2", 11, "DISABILITY", date(2026, 6, 1), Decimal("20000.00"), Decimal("18000.00"), "PAID"),
            (3, "CLM-3", 999, "DEATH", date(2026, 11, 1), Decimal("100000.00"), None, "SUBMITTED"),  # orphan
        ],
        ["claim_id", "claim_number", "policy_id", "claim_type", "claim_date",
         "claim_amount", "approved_amount", "status"],
    )


def test_fact_claims_grain_is_one_row_per_claim(claims, policies):
    fact = build_fact_claims(claims, policies, AS_OF)
    assert fact.count() == claims.count()
    assert fact.select("claim_id").distinct().count() == fact.count()


def test_fact_claims_measures_and_keys(claims, policies):
    rows = {r["claim_id"]: r for r in build_fact_claims(claims, policies, AS_OF).collect()}

    open_claim = rows[1]
    assert open_claim["policyholder_id"] == 1 and open_claim["agent_id"] == 100
    assert open_claim["claim_date_key"] == 20261208
    assert open_claim["is_open"] is True and open_claim["days_open"] == 10

    paid_claim = rows[2]
    assert paid_claim["is_open"] is False and paid_claim["days_open"] is None
    assert paid_claim["payout_ratio"] == Decimal("0.9000")


def test_fact_claims_orphan_gets_unknown_member(claims, policies):
    orphan = [r for r in build_fact_claims(claims, policies, AS_OF).collect() if r["claim_id"] == 3][0]
    assert orphan["policyholder_id"] == UNKNOWN_KEY
    assert orphan["agent_id"] == UNKNOWN_KEY


def test_fact_premiums_looks_up_dimension_keys(spark, policies):
    payments = spark.createDataFrame(
        [(1, 10, date(2026, 12, 1), Decimal("75.00"), "ACH")],
        ["payment_id", "policy_id", "payment_date", "amount", "payment_method"],
    )
    row = build_fact_premiums(payments, policies).collect()[0]
    assert row["policyholder_id"] == 1 and row["agent_id"] == 100
    assert row["payment_date_key"] == 20261201
    assert row["premium_amount"] == Decimal("75.00")
