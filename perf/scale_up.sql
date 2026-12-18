-- ===========================================================================
-- Scale the source database up to a realistic size for performance testing.
--
-- With ~90k rows every query is fast, so indexes make little visible
-- difference. This grows premium_payments to ~2M rows and claims to ~200k,
-- generated inside PostgreSQL with generate_series (seconds, not minutes).
--
-- updated_at is spread over the past year so the incremental-extract query
-- (WHERE updated_at > watermark) is selective, like it is in production.
-- Run once:  python benchmark.py scale-up
-- ===========================================================================

INSERT INTO premium_payments (policy_id, payment_date, amount, payment_method, created_at, updated_at)
SELECT
    p.policy_id,
    current_date - (g * 30),
    round(p.annual_premium / 12, 2),
    (ARRAY['ACH', 'ACH', 'ACH', 'CARD', 'CHECK'])[1 + floor(random() * 5)::int],
    now() - random() * interval '365 days',
    now() - random() * interval '365 days'
FROM policies p
CROSS JOIN generate_series(13, 300) AS g;     -- ~24 years of monthly history per policy

INSERT INTO claims (claim_number, policy_id, claim_type, claim_date, claim_amount,
                    approved_amount, status, created_at, updated_at)
SELECT
    'CLM-S' || p.policy_id || '-' || g,
    p.policy_id,
    CASE WHEN p.product_type = 'DISABILITY_INCOME' THEN 'DISABILITY' ELSE 'ACCELERATED_BENEFIT' END,
    current_date - (random() * 3650)::int,
    round((p.face_amount * (0.05 + random() * 0.3))::numeric, 2),
    NULL,
    (ARRAY['SUBMITTED', 'UNDER_REVIEW', 'APPROVED', 'DENIED', 'PAID', 'PAID', 'PAID', 'PAID'])
        [1 + floor(random() * 8)::int],
    now() - random() * interval '365 days',
    now() - random() * interval '365 days'
FROM policies p
CROSS JOIN generate_series(1, 30) AS g;

-- Refresh planner statistics so PostgreSQL knows the new table sizes.
ANALYZE;
