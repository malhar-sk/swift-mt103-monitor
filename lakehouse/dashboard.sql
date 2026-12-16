-- Dashboard queries for the payments lakehouse (Databricks SQL).
-- Replace workspace.payments with the pipeline's catalog and schema if you changed them.

-- 1. Health over the last hour: volume, SLA breaches and ack latency per minute
SELECT s.minute,
       s.sent,
       s.sla_breaches,
       round(s.breach_rate * 100, 2) AS breach_pct,
       l.p50_ms,
       l.p95_ms
FROM workspace.payments.gold_sla_per_minute s
LEFT JOIN workspace.payments.gold_ack_latency l USING (minute)
WHERE s.minute >= current_timestamp() - INTERVAL 1 HOUR
ORDER BY s.minute;

-- 2. Busiest corridors
SELECT sender_bic || ' -> ' || receiver_bic AS corridor, currency, payments, total_amount, avg_amount
FROM workspace.payments.gold_corridor_volume
ORDER BY payments DESC
LIMIT 10;

-- 3. Data-quality scorecard: injected faults caught, and valid payments wrongly quarantined
SELECT injected_fault, messages, caught, round(catch_rate * 100, 2) AS catch_pct
FROM workspace.payments.gold_quality_scorecard
ORDER BY injected_fault;

-- 4. Why payments were quarantined
SELECT reason, count(*) AS payments
FROM workspace.payments.quarantine_payments
LATERAL VIEW explode(reasons) r AS reason
GROUP BY reason
ORDER BY payments DESC;

-- 5. Reconciliation: every sent payment is either valid or quarantined (difference must be 0)
SELECT (SELECT count(*) FROM workspace.payments.payments_checked) AS sent,
       (SELECT count(*) FROM workspace.payments.silver_payments) AS valid,
       (SELECT count(*) FROM workspace.payments.quarantine_payments) AS quarantined,
       (SELECT count(*) FROM workspace.payments.payments_checked)
         - (SELECT count(*) FROM workspace.payments.silver_payments)
         - (SELECT count(*) FROM workspace.payments.quarantine_payments) AS difference;
