-- How much of the activity has a language at all (ADR-0005). Shown next to every Q5 number.
SELECT
  sum(events) AS human_events,
  sum(CASE WHEN language <> 'unknown' THEN events ELSE 0 END) AS known_events
FROM gold.mart_language_trends
