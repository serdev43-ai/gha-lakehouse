-- Overview tiles: one row per day.
SELECT
  event_date,
  count(*) AS active_repos,
  sum(events) AS events,
  sum(bot_events) AS bot_events,
  sum(stars) AS stars,
  sum(prs_merged) AS prs_merged
FROM gold.fct_repo_daily_activity
GROUP BY event_date
ORDER BY event_date
