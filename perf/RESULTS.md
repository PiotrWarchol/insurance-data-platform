# PostgreSQL performance tuning results

Dataset: 2,080,479 premium payments, 209,066 claims (RDS PostgreSQL 16, db.t4g.micro). Median of 5 runs of `EXPLAIN (ANALYZE, BUFFERS)`.

| Query | Before (ms) | After (ms) | Speedup | Pages read before → after |
|---|---:|---:|---:|---:|
| Q1 customer claims lookup | 168.05 | 0.26 | 646x | 3,427 → 100 |
| Q2 payment history (last 12) | 295.29 | 0.05 | 6,419x | 19,920 → 5 |
| Q3 incremental extract (last day) | 140.01 | 0.96 | 146x | 3,244 → 545 |
| Q4 open claims queue | 152.64 | 0.11 | 1,440x | 3,318 → 52 |

## Query plans

**Q1 customer claims lookup**
- Before: Seq Scan on claims; Seq Scan on policies
- After: Index Scan on policies using idx_policies_policyholder_id; Bitmap Heap Scan on claims; Bitmap Index Scan using idx_claims_policy_id

**Q2 payment history (last 12)**
- Before: Seq Scan on premium_payments
- After: Index Scan on premium_payments using idx_payments_policy_date

**Q3 incremental extract (last day)**
- Before: Seq Scan on claims
- After: Bitmap Heap Scan on claims; Bitmap Index Scan using idx_claims_updated_at

**Q4 open claims queue**
- Before: Seq Scan on claims
- After: Index Scan on claims using idx_claims_open_queue

## What changed and why

See `indexes.sql`: each index is tied to one query pattern. Foreign keys are not indexed automatically in PostgreSQL, so join lookups fell back to full sequential scans. A composite index serves both the filter and the ORDER BY for payment history, and a partial index covers only open claims for the work queue.

Trade-off: indexes slow down writes slightly and use disk space, so only indexes backed by a known, frequent query were added.
