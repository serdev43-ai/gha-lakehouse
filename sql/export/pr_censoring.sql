-- Q3 caveat: merged PRs that have no time to merge because they were opened before the window.
SELECT
  count(*) AS merged_prs,
  sum(CASE WHEN is_left_censored OR time_to_merge_hours IS NULL THEN 1 ELSE 0 END) AS censored_prs
FROM gold.fct_pull_request
WHERE is_merged
