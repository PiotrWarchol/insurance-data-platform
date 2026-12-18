-- ===========================================================================
-- Indexes, each tied to a real query pattern (see queries.sql).
--
-- Trade-off: every index speeds up reads but slows down INSERT/UPDATE a little
-- and uses disk. So we only add indexes that a known, frequent query needs.
-- ===========================================================================

-- Q1 customer portal: find a policyholder's policies, then their claims.
-- PostgreSQL does NOT index foreign keys automatically.
CREATE INDEX IF NOT EXISTS idx_policies_policyholder_id ON policies (policyholder_id);
CREATE INDEX IF NOT EXISTS idx_claims_policy_id         ON claims (policy_id);

-- Q2 payment history: filter by policy AND return newest first.
-- A composite index on (policy_id, payment_date DESC) serves both the filter
-- and the ORDER BY, so no separate sort step is needed.
CREATE INDEX IF NOT EXISTS idx_payments_policy_date ON premium_payments (policy_id, payment_date DESC);

-- Q3 incremental extraction (the Glue bronze job): WHERE updated_at > watermark.
CREATE INDEX IF NOT EXISTS idx_claims_updated_at   ON claims (updated_at);
CREATE INDEX IF NOT EXISTS idx_payments_updated_at ON premium_payments (updated_at);

-- Q4 open-claims work queue. A PARTIAL index only stores the open claims,
-- a small fraction of the table, so it's small and fast.
CREATE INDEX IF NOT EXISTS idx_claims_open_queue
    ON claims (claim_date)
    WHERE status IN ('SUBMITTED', 'UNDER_REVIEW');

ANALYZE;
