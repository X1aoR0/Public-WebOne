#!/usr/bin/env bash

# 该脚本用于打印日志
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deploy/docker-compose.yml"
CLICKHOUSE_PASSWORD="${WEBONE_CLICKHOUSE_PASSWORD:?set WEBONE_CLICKHOUSE_PASSWORD}"
CLICKHOUSE=(docker compose -f "${COMPOSE_FILE}" exec -T clickhouse clickhouse-client --user webone --password "${CLICKHOUSE_PASSWORD}")

usage() {
  cat <<'USAGE'
Usage:
  observability/scripts/logs.sh recent [limit]
  observability/scripts/logs.sh failures [limit]
  observability/scripts/logs.sh trace <trace_id>
  observability/scripts/logs.sh url <url_hash>
  observability/scripts/logs.sh domain-errors [minutes]

Examples:
  observability/scripts/logs.sh recent 20
  observability/scripts/logs.sh trace trace-vector-002
  observability/scripts/logs.sh url urlhash-vector-002
  observability/scripts/logs.sh domain-errors 30
USAGE
}

run_query() {
  local query="$1"
  "${CLICKHOUSE[@]}" --format PrettyCompact --query "${query}"
}

command="${1:-}"
case "${command}" in
  recent)
    limit="${2:-50}"
    run_query "
      SELECT ts, service, level, event, trace_id, url_hash, normalized_url, domain, error_type, message
      FROM webone_observability.service_logs
      ORDER BY ts DESC
      LIMIT ${limit}
    "
    ;;
  failures)
    limit="${2:-50}"
    run_query "
      SELECT ts, service, level, event, trace_id, url_hash, normalized_url, domain, error_type, message
      FROM webone_observability.service_logs
      WHERE level IN ('WARN', 'ERROR', 'FATAL')
      ORDER BY ts DESC
      LIMIT ${limit}
    "
    ;;
  trace)
    trace_id="${2:-}"
    if [[ -z "${trace_id}" ]]; then
      usage
      exit 2
    fi
    "${CLICKHOUSE[@]}" --format PrettyCompact --param_trace_id="${trace_id}" --query "
      SELECT ts, service, level, event, url_hash, normalized_url, domain, error_type, message, attrs
      FROM webone_observability.service_logs
      WHERE trace_id = {trace_id:String}
      ORDER BY ts ASC
    "
    ;;
  url)
    url_hash="${2:-}"
    if [[ -z "${url_hash}" ]]; then
      usage
      exit 2
    fi
    "${CLICKHOUSE[@]}" --format PrettyCompact --param_url_hash="${url_hash}" --query "
      SELECT ts, service, level, event, trace_id, normalized_url, domain, error_type, message, attrs
      FROM webone_observability.service_logs
      WHERE url_hash = {url_hash:String}
      ORDER BY ts ASC
    "
    ;;
  domain-errors)
    minutes="${2:-30}"
    run_query "
      SELECT domain, service, error_type, count() AS error_count, max(ts) AS last_seen
      FROM webone_observability.service_logs
      WHERE ts >= now() - INTERVAL ${minutes} MINUTE
        AND level IN ('WARN', 'ERROR', 'FATAL')
      GROUP BY domain, service, error_type
      ORDER BY error_count DESC, last_seen DESC
      LIMIT 50
    "
    ;;
  ""|-h|--help|help)
    usage
    ;;
  *)
    usage
    exit 2
    ;;
esac
