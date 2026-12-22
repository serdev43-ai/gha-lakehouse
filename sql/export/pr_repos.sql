-- Q3: top 100 repos by merged PRs over the window, at least 10 of them with a known opening.
SELECT
  r.repo_name,
  count(*) AS merged_prs,
  percentile_approx(p.time_to_merge_hours, 0.5, 10000) AS median_hours,
  percentile_approx(p.time_to_merge_hours, 0.9, 10000) AS p90_hours
FROM gold.fct_pull_request AS p
JOIN gold.dim_repo AS r ON r.repo_id = p.repo_id AND r.is_current
WHERE p.is_merged AND NOT p.is_left_censored AND p.time_to_merge_hours IS NOT NULL
GROUP BY p.repo_id, r.repo_name
HAVING count(*) >= 10
ORDER BY merged_prs DESC, r.repo_name
LIMIT 100
