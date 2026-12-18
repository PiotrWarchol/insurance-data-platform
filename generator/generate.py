"""
Synthetic data generator for the insurance source database (RDS PostgreSQL).

Three commands:
    python generate.py init-schema               # create tables + triggers
    python generate.py initial --policyholders 5000   # one-time bulk load
    python generate.py daily                     # simulate one day of activity

Connection settings come from environment variables:
    DB_HOST        RDS hostname            (terraform output -raw db_host)
    DB_SECRET_ARN  Secrets Manager ARN     (terraform output -raw db_secret_arn)
    DB_NAME        database name           (default: insurance)
    AWS_PROFILE    AWS CLI profile         (default: piotr-dev)
    AWS_REGION     AWS region              (default: us-east-2)

A small share of rows is deliberately "dirty" (missing emails, lowercase
states, stray whitespace) so the silver layer and data-quality checks have
something real to clean and catch.
"""

import argparse
import json
import os
import random
import sys
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import boto3
import psycopg
from faker import Faker

fake = Faker("en_US")

# product -> (min face amount, max face amount, annual premium as share of face)
PRODUCTS = {
    "TERM_LIFE": (100_000, 2_000_000, 0.0015),
    "WHOLE_LIFE": (50_000, 1_000_000, 0.0120),
    "UNIVERSAL_LIFE": (100_000, 1_500_000, 0.0080),
    "DISABILITY_INCOME": (24_000, 180_000, 0.0200),
}
PRODUCT_WEIGHTS = [0.45, 0.25, 0.15, 0.15]

CLAIM_TYPES = {
    "TERM_LIFE": ["DEATH", "ACCELERATED_BENEFIT"],
    "WHOLE_LIFE": ["DEATH", "ACCELERATED_BENEFIT"],
    "UNIVERSAL_LIFE": ["DEATH", "ACCELERATED_BENEFIT"],
    "DISABILITY_INCOME": ["DISABILITY"],
}

REGIONS = ["Midwest", "Northeast", "South", "West"]
PAYMENT_METHODS = ["ACH", "CARD", "CHECK"]
PAYMENT_WEIGHTS = [0.70, 0.20, 0.10]


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def money(value: float) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def random_date(start: date, end: date) -> date:
    if end <= start:
        return start
    return start + timedelta(days=random.randint(0, (end - start).days))


def get_connection() -> psycopg.Connection:
    """
    Open a database connection.

    AWS (default): credentials come from Secrets Manager over SSL.
    Local testing: set DB_USER (and optionally DB_PASSWORD, DB_PORT, DB_SSLMODE)
    to connect to a local PostgreSQL without AWS.
    """
    host = os.environ.get("DB_HOST")
    if not host:
        sys.exit("Set DB_HOST first (see the docstring at the top of this file).")

    common = {
        "host": host,
        "port": int(os.environ.get("DB_PORT", "5432")),
        "dbname": os.environ.get("DB_NAME", "insurance"),
        "connect_timeout": 15,
    }

    if os.environ.get("DB_USER"):  # local mode
        return psycopg.connect(
            user=os.environ["DB_USER"],
            password=os.environ.get("DB_PASSWORD", ""),
            sslmode=os.environ.get("DB_SSLMODE", "prefer"),
            **common,
        )

    secret_arn = os.environ.get("DB_SECRET_ARN")
    if not secret_arn:
        sys.exit("Set DB_SECRET_ARN (AWS) or DB_USER (local database).")

    session = boto3.Session(
        profile_name=os.environ.get("AWS_PROFILE", "piotr-dev"),
        region_name=os.environ.get("AWS_REGION", "us-east-2"),
    )
    secret = json.loads(
        session.client("secretsmanager").get_secret_value(SecretId=secret_arn)["SecretString"]
    )
    return psycopg.connect(
        user=secret["username"], password=secret["password"], sslmode="require", **common
    )


def make_policyholder(dirty_rate: float) -> dict:
    first, last = fake.first_name(), fake.last_name()
    email = f"{first}.{last}{random.randint(1, 999)}@{fake.free_email_domain()}".lower()
    state = fake.state_abbr(include_territories=False)

    # Inject realistic data-quality problems into a small share of rows.
    if random.random() < dirty_rate:
        problem = random.choice(["missing_email", "lowercase_state", "whitespace"])
        if problem == "missing_email":
            email = None
        elif problem == "lowercase_state":
            state = state.lower()
        else:
            first, last = f" {first}", f"{last} "

    return {
        "first_name": first,
        "last_name": last,
        "date_of_birth": fake.date_of_birth(minimum_age=22, maximum_age=80),
        "email": email,
        "city": fake.city(),
        "state": state,
        "zip_code": fake.zipcode(),
    }


def make_policy(policyholder_id: int, agent_id: int, policy_number: str, today: date) -> dict:
    product = random.choices(list(PRODUCTS), weights=PRODUCT_WEIGHTS)[0]
    lo, hi, rate = PRODUCTS[product]
    face = round(random.randint(lo, hi), -3)
    return {
        "policy_number": policy_number,
        "policyholder_id": policyholder_id,
        "agent_id": agent_id,
        "product_type": product,
        "face_amount": money(face),
        "annual_premium": money(face * rate * random.uniform(0.8, 1.3)),
        "issue_date": random_date(date(2012, 1, 1), today - timedelta(days=30)),
        "status": random.choices(["ACTIVE", "LAPSED", "SURRENDERED"], weights=[0.85, 0.10, 0.05])[0],
    }


def copy_rows(cur, table: str, columns: list[str], rows: list[tuple]) -> None:
    """Bulk-load rows with PostgreSQL COPY, far faster than row-by-row INSERTs."""
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------
def init_schema() -> None:
    sql = (Path(__file__).parent / "schema.sql").read_text()
    with get_connection() as conn:
        conn.execute(sql)
    print("Schema created.")


def initial_load(n_policyholders: int, n_agents: int, dirty_rate: float) -> None:
    today = date.today()

    with get_connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM policyholders")
        if cur.fetchone()[0] > 0:
            sys.exit("Tables already contain data. Initial load only runs on an empty database.")

        # Agents
        agents = [
            (i, fake.first_name(), fake.last_name(), random.choice(REGIONS),
             random_date(date(2005, 1, 1), today - timedelta(days=90)))
            for i in range(1, n_agents + 1)
        ]
        copy_rows(cur, "agents", ["agent_id", "first_name", "last_name", "region", "hire_date"], agents)

        # Policyholders
        ph_cols = ["policyholder_id", "first_name", "last_name", "date_of_birth",
                   "email", "city", "state", "zip_code"]
        policyholders = []
        for i in range(1, n_policyholders + 1):
            p = make_policyholder(dirty_rate)
            policyholders.append((i, *[p[c] for c in ph_cols[1:]]))
        copy_rows(cur, "policyholders", ph_cols, policyholders)

        # Policies: each policyholder owns 1-3 policies
        pol_cols = ["policy_id", "policy_number", "policyholder_id", "agent_id", "product_type",
                    "face_amount", "annual_premium", "issue_date", "status"]
        policies = []
        policy_id = 0
        for ph_id in range(1, n_policyholders + 1):
            for _ in range(random.choices([1, 2, 3], weights=[0.70, 0.22, 0.08])[0]):
                policy_id += 1
                p = make_policy(ph_id, random.randint(1, n_agents), f"POL-{policy_id:08d}", today)
                policies.append({"policy_id": policy_id, **p})

        # Premium payments: monthly payments for the last 12 months
        payments = []
        payment_id = 0
        one_year_ago = today - timedelta(days=365)
        for p in policies:
            if p["status"] != "ACTIVE":
                continue
            monthly = money(float(p["annual_premium"]) / 12)
            method = random.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0]
            pay_date = max(p["issue_date"], one_year_ago)
            while pay_date <= today:
                payment_id += 1
                payments.append((payment_id, p["policy_id"], pay_date, monthly, method))
                pay_date += timedelta(days=30)

        # Claims: about 3% of policies have a claim in the last two years
        claims = []
        claim_id = 0
        for p in policies:
            if random.random() >= 0.03:
                continue
            claim_id += 1
            claim_type = random.choice(CLAIM_TYPES[p["product_type"]])
            amount = float(p["face_amount"]) * (1.0 if claim_type == "DEATH" else random.uniform(0.1, 0.5))
            status = random.choices(
                ["SUBMITTED", "UNDER_REVIEW", "APPROVED", "DENIED", "PAID"],
                weights=[0.05, 0.10, 0.10, 0.10, 0.65],
            )[0]
            approved = money(amount * random.uniform(0.8, 1.0)) if status in ("APPROVED", "PAID") else None
            claims.append((claim_id, f"CLM-{claim_id:08d}", p["policy_id"], claim_type,
                           random_date(today - timedelta(days=730), today), money(amount), approved, status))
            if claim_type == "DEATH" and status == "PAID":
                p["status"] = "CLAIMED"

        copy_rows(cur, "policies", pol_cols, [tuple(p[c] for c in pol_cols) for p in policies])
        copy_rows(cur, "premium_payments",
                  ["payment_id", "policy_id", "payment_date", "amount", "payment_method"], payments)
        copy_rows(cur, "claims",
                  ["claim_id", "claim_number", "policy_id", "claim_type", "claim_date",
                   "claim_amount", "approved_amount", "status"], claims)

        # We supplied IDs explicitly, so move each identity sequence past the max ID.
        for table, col in [("agents", "agent_id"), ("policyholders", "policyholder_id"),
                           ("policies", "policy_id"), ("premium_payments", "payment_id"),
                           ("claims", "claim_id")]:
            cur.execute(f"SELECT setval(pg_get_serial_sequence('{table}', '{col}'), "
                        f"(SELECT COALESCE(max({col}), 1) FROM {table}))")

    print(f"Loaded {len(agents):,} agents, {len(policyholders):,} policyholders, "
          f"{len(policies):,} policies, {len(payments):,} payments, {len(claims):,} claims.")


def daily_run(dirty_rate: float) -> None:
    """Simulate one business day: new customers, payments, claims, status changes."""
    today = date.today()
    stats = {}

    with get_connection() as conn, conn.cursor() as cur:
        # 1. New policyholders, each with one new policy
        cur.execute("SELECT agent_id FROM agents")
        agent_ids = [r[0] for r in cur.fetchall()]
        new_customers = random.randint(10, 30)
        for _ in range(new_customers):
            p = make_policyholder(dirty_rate)
            cur.execute(
                """INSERT INTO policyholders (first_name, last_name, date_of_birth, email, city, state, zip_code)
                   VALUES (%(first_name)s, %(last_name)s, %(date_of_birth)s, %(email)s,
                           %(city)s, %(state)s, %(zip_code)s)
                   RETURNING policyholder_id""",
                p,
            )
            ph_id = cur.fetchone()[0]
            pol = make_policy(ph_id, random.choice(agent_ids), "PENDING", today)
            pol.update(issue_date=today, status="ACTIVE")
            cur.execute(
                """INSERT INTO policies (policy_number, policyholder_id, agent_id, product_type,
                                         face_amount, annual_premium, issue_date, status)
                   VALUES (%(policy_number)s, %(policyholder_id)s, %(agent_id)s, %(product_type)s,
                           %(face_amount)s, %(annual_premium)s, %(issue_date)s, %(status)s)
                   RETURNING policy_id""",
                pol,
            )
            new_id = cur.fetchone()[0]
            cur.execute("UPDATE policies SET policy_number = %s WHERE policy_id = %s",
                        (f"POL-{new_id:08d}", new_id))
        stats["new_policyholders"] = new_customers

        # 2. Premium payments from ~1/30th of active policies (monthly cadence)
        cur.execute(
            """INSERT INTO premium_payments (policy_id, payment_date, amount, payment_method)
               SELECT policy_id, %s, round(annual_premium / 12, 2),
                      (ARRAY['ACH','ACH','ACH','CARD','CHECK'])[1 + floor(random() * 5)::int]
               FROM policies
               WHERE status = 'ACTIVE' AND random() < 1.0 / 30""",
            (today,),
        )
        stats["premium_payments"] = cur.rowcount

        # 3. Advance existing claims one step. Run later stages first so a
        #    claim can only move one status per day.
        cur.execute("UPDATE claims SET status = 'PAID' WHERE status = 'APPROVED' AND random() < 0.5")
        stats["claims_paid"] = cur.rowcount
        cur.execute(
            """UPDATE claims
               SET status = 'APPROVED',
                   approved_amount = round((claim_amount * (0.8 + random() * 0.2))::numeric, 2)
               WHERE status = 'UNDER_REVIEW' AND random() < 0.35"""
        )
        stats["claims_approved"] = cur.rowcount
        cur.execute("UPDATE claims SET status = 'DENIED' WHERE status = 'UNDER_REVIEW' AND random() < 0.05")
        stats["claims_denied"] = cur.rowcount
        cur.execute("UPDATE claims SET status = 'UNDER_REVIEW' WHERE status = 'SUBMITTED' AND random() < 0.5")
        stats["claims_to_review"] = cur.rowcount

        # 4. New claims on random active policies
        cur.execute(
            """SELECT policy_id, product_type, face_amount FROM policies
               WHERE status = 'ACTIVE' ORDER BY random() LIMIT %s""",
            (random.randint(5, 15),),
        )
        new_claims = cur.fetchall()
        for policy_id, product, face in new_claims:
            claim_type = random.choice(CLAIM_TYPES[product])
            amount = float(face) * (1.0 if claim_type == "DEATH" else random.uniform(0.1, 0.5))
            cur.execute(
                """INSERT INTO claims (claim_number, policy_id, claim_type, claim_date, claim_amount, status)
                   VALUES ('PENDING', %s, %s, %s, %s, 'SUBMITTED') RETURNING claim_id""",
                (policy_id, claim_type, today - timedelta(days=random.randint(0, 14)), money(amount)),
            )
            cid = cur.fetchone()[0]
            cur.execute("UPDATE claims SET claim_number = %s WHERE claim_id = %s", (f"CLM-{cid:08d}", cid))
        stats["new_claims"] = len(new_claims)

        # 5. A few active policies lapse (missed payments)
        cur.execute("UPDATE policies SET status = 'LAPSED' WHERE status = 'ACTIVE' AND random() < 0.001")
        stats["policies_lapsed"] = cur.rowcount

    print("Daily run complete:", ", ".join(f"{k}={v}" for k, v in stats.items()))


def main() -> None:
    parser = argparse.ArgumentParser(description="Insurance source-system data generator")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-schema", help="Create tables and triggers")

    initial = sub.add_parser("initial", help="One-time bulk load into empty tables")
    initial.add_argument("--policyholders", type=int, default=5000)
    initial.add_argument("--agents", type=int, default=150)
    initial.add_argument("--dirty-rate", type=float, default=0.02)
    initial.add_argument("--seed", type=int, default=42)

    daily = sub.add_parser("daily", help="Simulate one day of business activity")
    daily.add_argument("--dirty-rate", type=float, default=0.02)

    args = parser.parse_args()

    if args.command == "init-schema":
        init_schema()
    elif args.command == "initial":
        random.seed(args.seed)
        Faker.seed(args.seed)
        initial_load(args.policyholders, args.agents, args.dirty_rate)
    elif args.command == "daily":
        daily_run(args.dirty_rate)


if __name__ == "__main__":
    main()
