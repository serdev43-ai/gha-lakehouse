-- Project-side run log (ops.job_runs, written by every task): per day and task.
SELECT date(started_at) AS day,
       task,
       count(*) AS runs,
       count_if(status = 'failed') AS failed,
       round(sum(duration_s) / 60, 1) AS minutes,
       sum(rows_written) AS rows_written,
       round(sum(bytes_written) / 1e6, 1) AS mb_written
FROM IDENTIFIER(:catalog || '.ops.job_runs')
GROUP BY 1, 2
ORDER BY 1 DESC, 2
