"""End-to-end: messy bronze -> silver -> gold -> quality checks, all locally."""
from datetime import date, datetime
from decimal import Decimal

from transforms.gold import (
    build_dim_agent, build_dim_policy, build_dim_policyholder,
    build_fact_claims, build_fact_premiums,
)
from transforms.quality import ERROR, FAIL, enforce_quality_gate, run_gold_checks
from transforms.silver import to_silver

AS_OF = date(2026, 12, 18)
T1, T2 = datetime(2026, 12, 1), datetime(2026, 12, 2)
AUDIT = ["_batch_id", "_ingested_at", "_source_table"]


def test_bronze_to_gold_passes_quality_gate(spark):
    bronze_ph = spark.createDataFrame(
        [(1, " Anna", "Nowak", date(1990, 1, 1), "a@x.com", "Milwaukee", "wi", T1, "b1", T1, "policyholders")],
        ["policyholder_id", "first_name", "last_name", "date_of_birth", "email", "city", "state",
         "updated_at", *AUDIT],
    )
    bronze_agents = spark.createDataFrame(
        [(100, "Sam", "Ray", "Midwest", date(2015, 3, 1), T1, "b1", T1, "agents")],
        ["agent_id", "first_name", "last_name", "region", "hire_date", "updated_at", *AUDIT],
    )
    bronze_pol = spark.createDataFrame(
        [(10, "POL-10", 1, 100, "TERM_LIFE", Decimal("500000.00"), Decimal("900.00"), date(2020, 1, 1),
          "ACTIVE", T1, "b1", T1, "policies")],
        ["policy_id", "policy_number", "policyholder_id", "agent_id", "product_type", "face_amount",
         "annual_premium", "issue_date", "status", "updated_at", *AUDIT],
    )
    # The same claim twice: SUBMITTED, then PAID. Silver must keep only PAID.
    bronze_claims = spark.createDataFrame(
        [
            (1, "CLM-1", 10, "DEATH", date(2026, 12, 1), Decimal("500000.00"), None, "SUBMITTED",
             T1, "b1", T1, "claims"),
            (1, "CLM-1", 10, "DEATH", date(2026, 12, 1), Decimal("500000.00"), Decimal("480000.00"), "PAID",
             T2, "b2", T2, "claims"),
        ],
        ["claim_id", "claim_number", "policy_id", "claim_type", "claim_date", "claim_amount",
         "approved_amount", "status", "updated_at", *AUDIT],
    )
    bronze_pay = spark.createDataFrame(
        [(1, 10, date(2026, 12, 1), Decimal("75.00"), "ACH", T1, "b1", T1, "premium_payments")],
        ["payment_id", "policy_id", "payment_date", "amount", "payment_method", "updated_at", *AUDIT],
    )

    ph = to_silver(bronze_ph, "policyholders")
    agents = to_silver(bronze_agents, "agents")
    pol = to_silver(bronze_pol, "policies")
    claims = to_silver(bronze_claims, "claims")
    pay = to_silver(bronze_pay, "premium_payments")

    gold = {
        "dim_policyholder": build_dim_policyholder(ph, AS_OF),
        "dim_agent": build_dim_agent(agents, AS_OF),
        "dim_policy": build_dim_policy(pol),
        "fact_claims": build_fact_claims(claims, pol, AS_OF),
        "fact_premiums": build_fact_premiums(pay, pol),
    }

    fact = gold["fact_claims"].collect()
    assert len(fact) == 1 and fact[0]["claim_status"] == "PAID"

    results = run_gold_checks(gold)
    assert not [r for r in results if r.severity == ERROR and r.status == FAIL]
    enforce_quality_gate(results)  # must not raise
