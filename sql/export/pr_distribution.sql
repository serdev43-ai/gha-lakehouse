-- Q3: how long merged PRs were open. Buckets in display order.
WITH b AS (
  SELECT
    CASE
      WHEN time_to_merge_hours * 60 < 1 THEN 1
      WHEN time_to_merge_hours * 60 < 10 THEN 2
      WHEN time_to_merge_hours < 1 THEN 3
      WHEN time_to_merge_hours < 6 THEN 4
      WHEN time_to_merge_hours < 24 THEN 5
      WHEN time_to_merge_hours < 168 THEN 6
      ELSE 7
    END AS bucket
  FROM gold.fct_pull_request
  WHERE is_merged AND NOT is_left_censored AND time_to_merge_hours IS NOT NULL
)
SELECT
  bucket,
  element_at(
    array('under 1 min', '1-10 min', '10-60 min', '1-6 h', '6-24 h', '1-7 days', 'over 7 days'),
    bucket
  ) AS label,
  count(*) AS merged_prs
FROM b
GROUP BY bucket
ORDER BY bucket
