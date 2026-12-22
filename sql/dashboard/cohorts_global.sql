-- Contributors page (Q4): retention of global cohorts. Aggregates only, no person is listed.
SELECT
  date_format(cohort_month, 'yyyy-MM') AS cohort,
  months_since_first,
  retained,
  cohort_size,
  rate
FROM gold.mart_contributor_cohorts
WHERE scope = 'global'
ORDER BY cohort, months_since_first
