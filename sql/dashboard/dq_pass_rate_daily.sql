-- DQ page: pass rate per day and layer (skipped checks are not counted as passed or failed).
-- Unqualified names: run with the target catalog as the default (dashboard dataset / USE CATALOG).
SELECT
  date(ts) AS day,
  layer,
  count(*) AS checks,
  sum(CASE WHEN status = 'pass' THEN 1 ELSE 0 END) AS passed,
  sum(CASE WHEN status = 'fail' THEN 1 ELSE 0 END) AS failed,
  round(avg(CASE WHEN status = 'pass' THEN 1.0 WHEN status = 'fail' THEN 0.0 END), 4) AS pass_rate,
  sum(CASE WHEN status = 'fail' AND severity = 'error' THEN 1 ELSE 0 END) AS blocking_failures
FROM ops.dq_results
GROUP BY date(ts), layer
ORDER BY day, layer
