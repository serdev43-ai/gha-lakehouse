-- Q_point: one repo's daily activity over the window (point predicate on repo_id).
SELECT event_date, event_type, count(*) AS events, count(DISTINCT actor_id) AS actors
FROM {events}
WHERE repo_id = {repo_id}
GROUP BY event_date, event_type
ORDER BY event_date, event_type
