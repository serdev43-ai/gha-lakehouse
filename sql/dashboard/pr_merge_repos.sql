-- PR health page (Q3): repos with at least 10 merged PRs in the latest week of the mart.
SELECT r.repo_name, m.week, m.n_merged, m.median_hours, m.p90_hours
FROM gold.mart_pr_time_to_merge AS m
JOIN gold.dim_repo AS r ON r.repo_id = m.repo_id AND r.is_current
WHERE m.scope = 'repo'
  AND m.n_merged >= 10
  AND m.week = (SELECT max(week) FROM gold.mart_pr_time_to_merge)
ORDER BY m.median_hours DESC, r.repo_name
LIMIT 200
