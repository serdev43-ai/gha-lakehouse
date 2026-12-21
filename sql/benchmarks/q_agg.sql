-- Q_agg: language share of events per week (full scan + join to the current dim_repo row).
SELECT date_trunc('WEEK', e.event_date) AS week,
       coalesce(r.primary_language, 'unknown') AS language,
       count(*) AS events
FROM {events} e
LEFT JOIN {dim_repo} r ON r.repo_id = e.repo_id AND r.is_current
GROUP BY 1, 2
ORDER BY 1, 3 DESC, 2
