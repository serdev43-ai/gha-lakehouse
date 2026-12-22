-- Languages page (Q5): weekly share among repos whose language is known, top 8 languages.
-- `known_share` is the part of all human events those repos cover (ADR-0005: low without enrichment).
WITH known AS (
  SELECT language, week, events, repos FROM gold.mart_language_trends WHERE language <> 'unknown'
),
top AS (
  SELECT language FROM known GROUP BY language ORDER BY sum(events) DESC, language LIMIT 8
),
totals AS (
  SELECT
    week,
    sum(CASE WHEN language <> 'unknown' THEN events ELSE 0 END) AS known_events,
    sum(events) AS all_events
  FROM gold.mart_language_trends
  GROUP BY week
)
SELECT
  k.language,
  k.week,
  k.events,
  k.repos,
  round(k.events / t.known_events, 4) AS share_of_known,
  round(t.known_events / t.all_events, 4) AS known_share
FROM known AS k
JOIN top ON top.language = k.language
JOIN totals AS t ON t.week = k.week
ORDER BY k.week, k.events DESC
