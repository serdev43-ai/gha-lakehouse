-- DQ page: failed checks of the latest run of each layer, blocking (error) first.
WITH latest AS (
  SELECT layer, max(ts) AS ts FROM ops.dq_results GROUP BY layer
)
SELECT r.layer, r.`table`, r.`check`, r.severity, r.observed, r.threshold, r.details, r.run_id, r.ts
FROM ops.dq_results AS r
JOIN latest AS l ON r.layer = l.layer AND r.ts = l.ts
WHERE r.status = 'fail'
ORDER BY CASE r.severity WHEN 'error' THEN 0 ELSE 1 END, r.layer, r.`table`, r.`check`
