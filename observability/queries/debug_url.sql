SELECT
    ts,
    service,
    level,
    event,
    trace_id,
    domain,
    error_type,
    message,
    attrs
FROM webone_observability.service_logs
WHERE url_hash = {url_hash:String}
ORDER BY ts ASC;
