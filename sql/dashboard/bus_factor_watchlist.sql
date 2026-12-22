-- Contributors page (Q6): active repos (>= 5 humans) where one or two people do half of the work.
SELECT
  r.repo_name,
  b.as_of_date,
  b.bus_factor,
  b.top_contributor_share,
  b.contributions,
  b.human_contributors
FROM gold.mart_bus_factor AS b
JOIN gold.dim_repo AS r ON r.repo_id = b.repo_id AND r.is_current
WHERE b.as_of_date = (SELECT max(as_of_date) FROM gold.mart_bus_factor)
  AND b.human_contributors >= 5
  AND b.bus_factor <= 2
ORDER BY b.contributions DESC, r.repo_name
LIMIT 200
