-- DQ page: share of bronze rows with Auto Loader rescued data, per landed hour.
SELECT
  _source_hour AS hour,
  count(*) AS rows,
  sum(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows,
  round(avg(CASE WHEN _rescued_data IS NOT NULL THEN 1.0 ELSE 0.0 END), 6) AS rescued_rate
FROM bronze.gha_events
GROUP BY _source_hour
ORDER BY min(_ingested_at), _source_hour
