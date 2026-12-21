-- Q_pr: time to merge for one org's repos (selective predicate on org_id, then a semi-join).
SELECT count(*) AS merged_prs,
       percentile(p.time_to_merge_hours, 0.5) AS median_hours,
       percentile(p.time_to_merge_hours, 0.9) AS p90_hours
FROM {pr} p
WHERE p.is_merged
  AND p.time_to_merge_hours IS NOT NULL
  AND p.repo_id IN (SELECT DISTINCT repo_id FROM {events} WHERE org_id = {org_id})
