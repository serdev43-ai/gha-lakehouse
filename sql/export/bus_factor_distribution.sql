-- Q6: repos with at least 5 human contributors, by bus factor (11 = 11 or more).
SELECT least(bus_factor, 11) AS bus_factor, count(*) AS repos
FROM gold.mart_bus_factor
WHERE as_of_date = (SELECT max(as_of_date) FROM gold.mart_bus_factor)
  AND human_contributors >= 5
GROUP BY least(bus_factor, 11)
ORDER BY 1
