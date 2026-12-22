-- Most starred repos of the last 7 observed days. Needs no baseline, so it also works for a short
-- window, where the velocity ranking (trending_repos.sql) cannot be computed yet.
WITH recent AS (
  SELECT f.*
  FROM gold.fct_repo_daily_activity AS f
  WHERE f.event_date > (SELECT date_sub(max(event_date), 7) FROM gold.fct_repo_daily_activity)
)
SELECT
  r.repo_name,
  sum(f.stars) AS stars,
  sum(f.forks) AS forks,
  sum(f.prs_opened) AS prs_opened,
  sum(f.issues_opened) AS issues_opened
FROM recent AS f
JOIN gold.dim_repo AS r ON r.repo_id = f.repo_id AND r.is_current
GROUP BY f.repo_id, r.repo_name
HAVING sum(f.stars) > 0
ORDER BY stars DESC, r.repo_name
LIMIT 50
