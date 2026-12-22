-- One row: what the numbers cover. Goes into every exported file.
SELECT
  min(event_date) AS window_start,
  max(event_date) AS data_as_of,
  count(DISTINCT event_date) AS days_observed,
  (SELECT max(sample_pct) FROM gold.mart_bot_share) AS sample_pct
FROM gold.fct_repo_daily_activity
