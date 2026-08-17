SELECT
    ts,
    service,
    level,
    event,
    trace_id,
    url_hash,
    domain,
    error_type,
    message
FROM webone_observability.service_logs
ORDER BY ts DESC
LIMIT 50;
