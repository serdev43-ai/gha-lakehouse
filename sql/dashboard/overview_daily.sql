-- Overview page: one row per day. Bots are counted separately, never dropped silently (Q2, Q7).
SELECT
  event_date,
  count(*) AS active_repos,
  sum(events) AS events,
  sum(human_events) AS human_events,
  sum(bot_events) AS bot_events,
  round(sum(bot_events) / sum(events), 4) AS bot_share,
  sum(stars) AS stars,
  sum(prs_merged) AS prs_merged
FROM gold.fct_repo_daily_activity
GROUP BY event_date
ORDER BY event_date
