-- Trending page (Q1): daily stars of the current top 8, for the line chart next to the table.
WITH top AS (
  SELECT repo_id
  FROM gold.mart_trending_repos
  WHERE as_of_date = (SELECT max(as_of_date) FROM gold.mart_trending_repos) AND `rank` <= 8
)
SELECT r.repo_name, f.event_date, f.stars
FROM gold.fct_repo_daily_activity AS f
JOIN top AS t ON t.repo_id = f.repo_id
JOIN gold.dim_repo AS r ON r.repo_id = f.repo_id AND r.is_current
ORDER BY r.repo_name, f.event_date
