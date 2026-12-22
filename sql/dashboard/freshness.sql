-- Overview page: newest event and load per layer against the SLA (docs/observability.md).
SELECT layer, max_event_time, last_success, event_lag_hours, load_lag_hours, sla_hours, is_stale
FROM ops.v_freshness
ORDER BY layer
