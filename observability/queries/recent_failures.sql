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
WHERE level IN ('WARN', 'ERROR', 'FATAL')
ORDER BY ts DESC
LIMIT 50;
