-- Q_range: top 100 repos by new stars in a date range (range predicate on event_date).
SELECT repo_id, count(*) AS stars
FROM {events}
WHERE event_type = 'WatchEvent'
  AND event_date BETWEEN DATE'{range_start}' AND DATE'{range_end}'
GROUP BY repo_id
ORDER BY stars DESC, repo_id
LIMIT 100
