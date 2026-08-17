SELECT
    domain,
    service,
    error_type,
    count() AS error_count,
    max(ts) AS last_seen
FROM webone_observability.service_logs
WHERE ts >= now() - INTERVAL 30 MINUTE
  AND level IN ('WARN', 'ERROR', 'FATAL')
GROUP BY
    domain,
    service,
    error_type
ORDER BY error_count DESC, last_seen DESC
LIMIT 50;
