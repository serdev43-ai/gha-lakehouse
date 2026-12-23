-- Trending page: daily stars of the 8 most starred repos of the last 7 loaded days. Every repo gets
-- a row for every day: without the zeros a line chart draws a slope across the missing days.
WITH recent AS (
  SELECT f.repo_id, f.event_date, f.stars
  FROM gold.fct_repo_daily_activity AS f
  WHERE f.event_date > (SELECT date_sub(max(event_date), 7) FROM gold.fct_repo_daily_activity)
),
top AS (
  SELECT repo_id, sum(stars) AS stars_7d
  FROM recent
  GROUP BY repo_id
  HAVING sum(stars) > 0
  ORDER BY stars_7d DESC, repo_id
  LIMIT 8
),
days AS (
  SELECT DISTINCT event_date FROM recent
)
SELECT r.repo_name, d.event_date, coalesce(s.stars, 0) AS stars
FROM top AS t
CROSS JOIN days AS d
JOIN gold.dim_repo AS r ON r.repo_id = t.repo_id AND r.is_current
LEFT JOIN recent AS s ON s.repo_id = t.repo_id AND s.event_date = d.event_date
ORDER BY r.repo_name, d.event_date
