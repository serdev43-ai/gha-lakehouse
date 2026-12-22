-- Trending page (Q1): the latest as_of_date of the mart. Empty until the window has 34 days of history.
SELECT
  t.`rank`,
  r.repo_name,
  t.as_of_date,
  t.stars_7d,
  t.stars_prev_7d,
  t.velocity,
  t.growth_ratio,
  t.z_score
FROM gold.mart_trending_repos AS t
JOIN gold.dim_repo AS r ON r.repo_id = t.repo_id AND r.is_current
WHERE t.as_of_date = (SELECT max(as_of_date) FROM gold.mart_trending_repos)
  AND t.`rank` <= 50
ORDER BY t.`rank`
