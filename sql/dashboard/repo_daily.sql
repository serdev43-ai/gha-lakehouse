-- Repo drill-down page (Q2): daily activity of the 500 most active repos (by human events).
WITH top AS (
  SELECT repo_id
  FROM gold.fct_repo_daily_activity
  GROUP BY repo_id
  ORDER BY sum(human_events) DESC, repo_id
  LIMIT 500
)
SELECT
  r.repo_name,
  f.event_date,
  f.pushes,
  f.prs_opened,
  f.prs_merged,
  f.issues_opened,
  f.issues_closed,
  f.stars,
  f.forks,
  f.unique_human_actors
FROM gold.fct_repo_daily_activity AS f
JOIN top AS t ON t.repo_id = f.repo_id
JOIN gold.dim_repo AS r ON r.repo_id = f.repo_id AND r.is_current
