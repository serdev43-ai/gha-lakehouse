-- DQ page: hours between the first and the last landed hour that have no bronze rows.
-- _source_hour is 'YYYY-MM-DD-H' (GH Archive file name, hour not zero-padded).
WITH landed AS (
  SELECT DISTINCT
    to_timestamp(
      concat(substr(_source_hour, 1, 10), ' ', lpad(substring_index(_source_hour, '-', -1), 2, '0')),
      'yyyy-MM-dd HH'
    ) AS hour_ts
  FROM bronze.gha_events
),
expected AS (
  SELECT explode(sequence(min(hour_ts), max(hour_ts), INTERVAL 1 HOUR)) AS hour_ts FROM landed
)
SELECT
  date_format(e.hour_ts, 'yyyy-MM-dd') || '-' || cast(hour(e.hour_ts) AS STRING) AS missing_hour,
  e.hour_ts
FROM expected AS e
LEFT ANTI JOIN landed AS l ON e.hour_ts = l.hour_ts
ORDER BY e.hour_ts
