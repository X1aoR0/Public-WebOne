SELECT
    ts,
    service,
    level,
    event,
    url_hash,
    domain,
    error_type,
    message,
    attrs
FROM webone_observability.service_logs
WHERE trace_id = {trace_id:String}
ORDER BY ts ASC;
