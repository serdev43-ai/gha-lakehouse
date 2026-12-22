-- Q3: weekly median and p90 over all repos, PRs whose opening was observed.
SELECT
  cast(date_trunc('week', merged_at) AS DATE) AS week,
  count(*) AS merged_prs,
  percentile_approx(time_to_merge_hours, 0.5, 10000) AS median_hours,
  percentile_approx(time_to_merge_hours, 0.9, 10000) AS p90_hours
FROM gold.fct_pull_request
WHERE is_merged AND NOT is_left_censored AND time_to_merge_hours IS NOT NULL
GROUP BY 1
ORDER BY 1
