-- Q5: weekly share among repos with a known language, top 10 languages of the window.
WITH known AS (
  SELECT language, week, events, repos FROM gold.mart_language_trends WHERE language <> 'unknown'
),
top AS (
  SELECT language FROM known GROUP BY language ORDER BY sum(events) DESC, language LIMIT 10
),
totals AS (
  SELECT week, sum(events) AS known_events FROM known GROUP BY week
)
SELECT k.language, k.week, k.events, k.repos, round(k.events / t.known_events, 4) AS share
FROM known AS k
JOIN top ON top.language = k.language
JOIN totals AS t ON t.week = k.week
ORDER BY k.week, k.events DESC, k.language
