-- PR health page (Q3): weekly trend over all repos. Left-censored PRs (opened before the window)
-- have no time to merge and are left out, as in mart_pr_time_to_merge.
SELECT
  cast(date_trunc('week', merged_at) AS DATE) AS week,
  count(*) AS merged_prs,
  percentile_approx(time_to_merge_hours, 0.5, 10000) AS median_hours,
  percentile_approx(time_to_merge_hours, 0.9, 10000) AS p90_hours
FROM gold.fct_pull_request
WHERE is_merged AND NOT is_left_censored AND time_to_merge_hours IS NOT NULL
GROUP BY 1
ORDER BY 1
