-- Reference copy of the benchmark queries (benchmark.py runs these).

-- Q1 customer portal: all claims for one policyholder
SELECT c.claim_number, c.claim_type, c.claim_date, c.claim_amount, c.status
FROM policies p
JOIN claims c ON c.policy_id = p.policy_id
WHERE p.policyholder_id = :policyholder_id
ORDER BY c.claim_date DESC;

-- Q2 payment history: last 12 payments for one policy
SELECT payment_date, amount, payment_method
FROM premium_payments
WHERE policy_id = :policy_id
ORDER BY payment_date DESC
LIMIT 12;

-- Q3 incremental extraction: rows changed in the last day (what the Glue job runs)
SELECT * FROM claims WHERE updated_at > now() - interval '1 day';

-- Q4 open-claims work queue: oldest open claims first
SELECT claim_number, claim_date, claim_amount, status
FROM claims
WHERE status IN ('SUBMITTED', 'UNDER_REVIEW')
ORDER BY claim_date
LIMIT 50;
