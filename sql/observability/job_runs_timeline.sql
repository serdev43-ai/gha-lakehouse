-- Duration and result of the project's job runs from the Lakeflow system table (last 14 days).
-- Availability of system.lakeflow.* on Free Edition: to be verified (free-edition-limits.md).
-- Job names are <job>_<target>, e.g. gha_daily_prod.
SELECT j.name AS job_name,
       t.run_id,
       min(t.period_start_time) AS started_at,
       max(t.period_end_time) AS ended_at,
       round((unix_timestamp(max(t.period_end_time))
              - unix_timestamp(min(t.period_start_time))) / 60, 1) AS minutes,
       max_by(t.result_state, t.period_end_time) AS result_state
FROM system.lakeflow.job_run_timeline t
JOIN system.lakeflow.jobs j ON j.workspace_id = t.workspace_id AND j.job_id = t.job_id
WHERE t.period_start_time >= current_timestamp() - INTERVAL 14 DAYS
  AND j.name LIKE 'gha\_%'
GROUP BY j.name, t.run_id
ORDER BY started_at DESC
