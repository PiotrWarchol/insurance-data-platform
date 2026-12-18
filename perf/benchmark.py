"""
PostgreSQL performance benchmark: measure, index, measure again.

    python benchmark.py scale-up            # one time: grow to ~2M payments, ~200k claims
    python benchmark.py run --label before  # measure with no indexes
    python benchmark.py add-indexes         # apply indexes.sql
    python benchmark.py run --label after   # measure again
    python benchmark.py report              # write RESULTS.md comparing the two
    python benchmark.py drop-indexes        # optional: reset to re-run the experiment

Uses EXPLAIN (ANALYZE, BUFFERS): PostgreSQL actually runs each query and reports
the real plan, timing, and how many 8 KB pages it read. Each query runs 5 times
and the median is kept, so one slow outlier doesn't skew the result.

Connection settings are the same environment variables as generator/generate.py.
"""

import argparse
import json
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent / "generator"))
from generate import get_connection  # noqa: E402

RESULTS_DIR = HERE / "results"
RUNS_PER_QUERY = 5

QUERIES = {
    "Q1 customer claims lookup": """
        SELECT c.claim_number, c.claim_type, c.claim_date, c.claim_amount, c.status
        FROM policies p JOIN claims c ON c.policy_id = p.policy_id
        WHERE p.policyholder_id = %(policyholder_id)s
        ORDER BY c.claim_date DESC""",
    "Q2 payment history (last 12)": """
        SELECT payment_date, amount, payment_method FROM premium_payments
        WHERE policy_id = %(policy_id)s
        ORDER BY payment_date DESC LIMIT 12""",
    "Q3 incremental extract (last day)": """
        SELECT * FROM claims WHERE updated_at > now() - interval '1 day'""",
    "Q4 open claims queue": """
        SELECT claim_number, claim_date, claim_amount, status FROM claims
        WHERE status IN ('SUBMITTED', 'UNDER_REVIEW')
        ORDER BY claim_date LIMIT 50""",
}

INDEX_NAMES = [
    "idx_policies_policyholder_id", "idx_claims_policy_id", "idx_payments_policy_date",
    "idx_claims_updated_at", "idx_payments_updated_at", "idx_claims_open_queue",
]


def scan_types(plan: dict) -> list[str]:
    """Walk the plan tree and list each scan, e.g. 'Seq Scan on claims'."""
    found = []
    if "Scan" in plan["Node Type"]:
        name = plan["Node Type"]
        if plan.get("Relation Name"):
            name += f" on {plan['Relation Name']}"
        if plan.get("Index Name"):
            name += f" using {plan['Index Name']}"
        found.append(name)
    for child in plan.get("Plans", []):
        found.extend(scan_types(child))
    return found


def explain(cur, sql: str, params: dict) -> dict:
    cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
    return cur.fetchone()[0][0]


def run(label: str) -> None:
    with get_connection() as conn, conn.cursor() as cur:
        # Pick a busy policyholder and policy so the lookups return real rows.
        cur.execute("""SELECT p.policyholder_id FROM policies p JOIN claims c USING (policy_id)
                       GROUP BY 1 ORDER BY count(*) DESC LIMIT 1""")
        policyholder_id = cur.fetchone()[0]
        cur.execute("""SELECT policy_id FROM premium_payments
                       GROUP BY 1 ORDER BY count(*) DESC LIMIT 1""")
        policy_id = cur.fetchone()[0]
        params = {"policyholder_id": policyholder_id, "policy_id": policy_id}

        cur.execute("SELECT count(*) FROM premium_payments")
        payments = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM claims")
        claims = cur.fetchone()[0]

        results = {"label": label, "row_counts": {"premium_payments": payments, "claims": claims},
                   "queries": {}}
        for name, sql in QUERIES.items():
            runs = [explain(cur, sql, params) for _ in range(RUNS_PER_QUERY)]
            last = runs[-1]
            results["queries"][name] = {
                "median_ms": round(statistics.median(r["Execution Time"] for r in runs), 3),
                "shared_buffers_read": last["Plan"].get("Shared Hit Blocks", 0)
                                       + last["Plan"].get("Shared Read Blocks", 0),
                "scans": scan_types(last["Plan"]),
            }
            q = results["queries"][name]
            print(f"{name:38s} {q['median_ms']:>10.3f} ms   {'; '.join(q['scans'])}")

    RESULTS_DIR.mkdir(exist_ok=True)
    (RESULTS_DIR / f"{label}.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\nSaved {RESULTS_DIR / f'{label}.json'}")


def run_sql_file(filename: str) -> None:
    with get_connection() as conn:
        conn.execute((HERE / filename).read_text(encoding="utf-8"))
    print(f"Applied {filename}")


def drop_indexes() -> None:
    with get_connection() as conn:
        for name in INDEX_NAMES:
            conn.execute(f"DROP INDEX IF EXISTS {name}")
        conn.execute("ANALYZE")
    print("Dropped benchmark indexes.")


def report() -> None:
    before = json.loads((RESULTS_DIR / "before.json").read_text(encoding="utf-8"))
    after = json.loads((RESULTS_DIR / "after.json").read_text(encoding="utf-8"))
    counts = before["row_counts"]

    lines = [
        "# PostgreSQL performance tuning results",
        "",
        f"Dataset: {counts['premium_payments']:,} premium payments, {counts['claims']:,} claims "
        f"(RDS PostgreSQL 16, db.t4g.micro). Median of {RUNS_PER_QUERY} runs of "
        "`EXPLAIN (ANALYZE, BUFFERS)`.",
        "",
        "| Query | Before (ms) | After (ms) | Speedup | Pages read before → after |",
        "|---|---:|---:|---:|---:|",
    ]
    for name, b in before["queries"].items():
        a = after["queries"][name]
        speedup = b["median_ms"] / a["median_ms"] if a["median_ms"] else float("inf")
        lines.append(
            f"| {name} | {b['median_ms']:,.2f} | {a['median_ms']:,.2f} | {speedup:,.0f}x | "
            f"{b['shared_buffers_read']:,} → {a['shared_buffers_read']:,} |"
        )

    lines += ["", "## Query plans", ""]
    for name, b in before["queries"].items():
        a = after["queries"][name]
        lines += [
            f"**{name}**",
            f"- Before: {'; '.join(b['scans'])}",
            f"- After: {'; '.join(a['scans'])}",
            "",
        ]
    lines += [
        "## What changed and why",
        "",
        "See `indexes.sql`: each index is tied to one query pattern. Foreign keys are not "
        "indexed automatically in PostgreSQL, so join lookups fell back to full sequential "
        "scans. A composite index serves both the filter and the ORDER BY for payment "
        "history, and a partial index covers only open claims for the work queue.",
        "",
        "Trade-off: indexes slow down writes slightly and use disk space, so only indexes "
        "backed by a known, frequent query were added.",
    ]
    (HERE / "RESULTS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("Wrote perf/RESULTS.md")


def main() -> None:
    parser = argparse.ArgumentParser(description="PostgreSQL index benchmark")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("scale-up")
    run_p = sub.add_parser("run")
    run_p.add_argument("--label", required=True, choices=["before", "after"])
    sub.add_parser("add-indexes")
    sub.add_parser("drop-indexes")
    sub.add_parser("report")
    args = parser.parse_args()

    if args.command == "scale-up":
        run_sql_file("scale_up.sql")
    elif args.command == "run":
        run(args.label)
    elif args.command == "add-indexes":
        run_sql_file("indexes.sql")
    elif args.command == "drop-indexes":
        drop_indexes()
    elif args.command == "report":
        report()


if __name__ == "__main__":
    main()
