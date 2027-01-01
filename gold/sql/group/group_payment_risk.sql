-- group_payment_risk (33a): failed loan payments from the FQF payment stream, one row per group person.
-- The stream names the customer by pseudonym (config/stream.yml customer_ref, src/lh/payref.py); it is turned back
-- into the FQF customer here, then into the group person. So a person with two FQF customer ids, or who is also a
-- BHG patient, is ONE row, never two. Windows whose reference matches no current FQF customer are left out (events
-- sent before 33a used made-up references). Built in the nightly group run, so it holds the stream up to then;
-- velocity alerts themselves are still mailed right away by the alerts workflow.
-- Reads _pay_windows: the FQF Gold windows of the same environment (gold.payment_failure_windows), or an empty table
-- with the same columns while the stream has not run there (lh/gold_sql.pay_windows).
-- Parameters: :fqf_catalog, and the pseudonym rule :ref_prefix, :ref_salt, :ref_digits.
WITH
customer AS (            -- every current FQF customer id, as its pseudonym, with the id that survives
  SELECT DISTINCT
    concat(:ref_prefix, substr(sha2(concat(:ref_salt, customer_id), 256), 1, :ref_digits)) AS customer_ref,
    master_customer_id
  FROM IDENTIFIER(:fqf_catalog || '.gold.dim_customer')
  WHERE is_current AND customer_key <> -1
),
win AS (                 -- each window once, with the group person it belongs to
  SELECT m.group_customer_key, w.window_start, w.failed_payments, w.failed_amount, w.is_alert,
         w.first_failed_ts, w.last_failed_ts
  FROM _pay_windows w
  JOIN customer c            ON c.customer_ref = w.customer_ref
  JOIN gold.map_group_customer m ON m.company_code = 'fqf' AND m.member_id = c.master_customer_id
)
SELECT
  w.group_customer_key,
  current_date()                                                                     AS as_of_date,
  p.is_shared,
  count(*)                                                                           AS failure_windows,
  CAST(sum(w.failed_payments) AS INT)                                                AS failed_payments,
  CAST(sum(w.failed_amount) AS DECIMAL(18,2))                                        AS failed_amount,
  CAST(sum(CASE WHEN w.is_alert THEN 1 ELSE 0 END) AS INT)                           AS alert_windows,
  CAST(sum(CASE WHEN w.window_start >= current_timestamp() - INTERVAL 7 DAYS
                THEN w.failed_payments ELSE 0 END) AS INT)                           AS failed_payments_7d,
  CAST(sum(CASE WHEN w.is_alert AND w.window_start >= current_timestamp() - INTERVAL 7 DAYS
                THEN 1 ELSE 0 END) AS INT)                                           AS alert_windows_7d,
  min(w.first_failed_ts)                                                             AS first_failed_ts,
  max(w.last_failed_ts)                                                              AS last_failed_ts
FROM win w
JOIN gold.dim_group_customer p ON p.group_customer_key = w.group_customer_key
GROUP BY w.group_customer_key, p.is_shared
