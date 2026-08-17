#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEPLOY_DIR="${ROOT_DIR}/deploy"

ECS1_ENV="${ECS1_ENV:-${DEPLOY_DIR}/.env.ecs1}"
ECS2_ENV="${ECS2_ENV:-${DEPLOY_DIR}/.env.ecs2}"

RESET_REDIS=1
RESET_KAFKA=1
RESET_MINIO=1
RESET_CLICKHOUSE=1
RESET_POLICY_MYSQL=1
RESET_IDENTITY_MYSQL=1
ASSUME_YES=0

usage() {
  cat <<'USAGE'
Reset WebOne ECS learning environment data.

This script can clear:
  - Redis current DB                (ECS1)
  - Redpanda/Kafka topics           (ECS1)
  - MinIO bucket objects            (ECS2)
  - ClickHouse observability tables (ECS1, schema preserved)
  - Policy Controller MySQL tables  (ECS1 webone_policy, schema preserved)
  - Identity MySQL tables           (ECS2 webone_indentity, schema preserved)

Policy and Identity live in TWO separate MySQL instances on TWO hosts, so
they are reset independently. Identity can be skipped or included on demand.

Usage:
  deploy/tools/reset_env.sh --yes

Options:
  --yes                Required to actually reset data.
  --redis-only         Reset only Redis.
  --kafka-only         Reset only Kafka topics.
  --minio-only         Reset only MinIO bucket objects.
  --clickhouse-only    Reset only ClickHouse observability tables.
  --policy-mysql-only  Reset only Policy Controller MySQL (ECS1 webone_policy).
  --identity-only      Reset only Identity MySQL (ECS2 webone_indentity).
  --mysql-only         Reset only both MySQL instances (policy + identity).
  --skip-redis         Do not reset Redis.
  --skip-kafka         Do not reset Kafka.
  --skip-minio         Do not reset MinIO.
  --skip-clickhouse    Do not reset ClickHouse.
  --skip-policy-mysql  Do not reset Policy Controller MySQL.
  --skip-identity      Do not reset Identity MySQL (keep identity data).
  --skip-mysql         Do not reset either MySQL instance.
  -h, --help           Show this help.

Environment:
  ECS1_ENV          Path to ECS1 env file. Default: deploy/.env.ecs1
  ECS2_ENV          Path to ECS2 env file. Default: deploy/.env.ecs2

Examples:
  deploy/tools/reset_env.sh --yes
  deploy/tools/reset_env.sh --yes --skip-identity      # reset everything except identity DB
  deploy/tools/reset_env.sh --yes --identity-only      # reset only identity DB
  deploy/tools/reset_env.sh --yes --redis-only
  ECS1_ENV=deploy/ecs1.env.example ECS2_ENV=deploy/ecs2.env.example deploy/tools/reset_env.sh --yes

Notes:
  - Stop Frontier/Fetcher/Stream/Cleaner/Policy Controller/Identity before a full reset.
  - Redis/Kafka/ClickHouse/Policy MySQL reset must run where those ECS1 targets
    are reachable (usually on ECS1). Policy MySQL binds the ECS1 VPC IP only.
  - MinIO and Identity MySQL reset connect to ECS2 over their configured hosts.
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --yes)
      ASSUME_YES=1
      ;;
    --redis-only)
      RESET_REDIS=1
      RESET_KAFKA=0
      RESET_MINIO=0
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=0
      ;;
    --kafka-only)
      RESET_REDIS=0
      RESET_KAFKA=1
      RESET_MINIO=0
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=0
      ;;
    --minio-only)
      RESET_REDIS=0
      RESET_KAFKA=0
      RESET_MINIO=1
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=0
      ;;
    --clickhouse-only)
      RESET_REDIS=0
      RESET_KAFKA=0
      RESET_MINIO=0
      RESET_CLICKHOUSE=1
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=0
      ;;
    --policy-mysql-only)
      RESET_REDIS=0
      RESET_KAFKA=0
      RESET_MINIO=0
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=1
      RESET_IDENTITY_MYSQL=0
      ;;
    --identity-only)
      RESET_REDIS=0
      RESET_KAFKA=0
      RESET_MINIO=0
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=1
      ;;
    --mysql-only)
      RESET_REDIS=0
      RESET_KAFKA=0
      RESET_MINIO=0
      RESET_CLICKHOUSE=0
      RESET_POLICY_MYSQL=1
      RESET_IDENTITY_MYSQL=1
      ;;
    --skip-redis)
      RESET_REDIS=0
      ;;
    --skip-kafka)
      RESET_KAFKA=0
      ;;
    --skip-minio)
      RESET_MINIO=0
      ;;
    --skip-clickhouse)
      RESET_CLICKHOUSE=0
      ;;
    --skip-policy-mysql)
      RESET_POLICY_MYSQL=0
      ;;
    --skip-identity)
      RESET_IDENTITY_MYSQL=0
      ;;
    --skip-mysql)
      RESET_POLICY_MYSQL=0
      RESET_IDENTITY_MYSQL=0
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [[ "${ASSUME_YES}" != "1" ]]; then
  echo "refusing to reset data without --yes" >&2
  usage >&2
  exit 2
fi

require_file() {
  local path="$1"
  if [[ ! -f "${path}" ]]; then
    echo "missing env file: ${path}" >&2
    exit 1
  fi
}

load_env_file() {
  local path="$1"
  local preserved_clickhouse_container="${WEBONE_CLICKHOUSE_CONTAINER-}"
  local preserved_clickhouse_database="${WEBONE_CLICKHOUSE_DATABASE-}"
  local preserved_clickhouse_user="${WEBONE_CLICKHOUSE_USER-}"
  local preserved_clickhouse_password="${WEBONE_CLICKHOUSE_PASSWORD-}"
  local preserved_clickhouse_tables="${CLICKHOUSE_TABLES-}"
  local preserved_mysql_host="${WEBONE_MYSQL_HOST-}"
  local preserved_mysql_port="${WEBONE_MYSQL_PORT-}"
  local preserved_mysql_user="${WEBONE_MYSQL_USER-}"
  local preserved_mysql_password="${WEBONE_MYSQL_PASSWORD-}"
  local preserved_policy_database="${WEBONE_POLICY_MYSQL_DATABASE-}"
  local preserved_identity_database="${WEBONE_IDENTITY_MYSQL_DATABASE-}"
  local preserved_policy_tables="${MYSQL_POLICY_TABLES-}"
  local preserved_identity_tables="${MYSQL_IDENTITY_TABLES-}"
  set -a
  # shellcheck disable=SC1090
  source "${path}"
  set +a
  if [[ -n "${preserved_clickhouse_container}" ]]; then WEBONE_CLICKHOUSE_CONTAINER="${preserved_clickhouse_container}"; fi
  if [[ -n "${preserved_clickhouse_database}" ]]; then WEBONE_CLICKHOUSE_DATABASE="${preserved_clickhouse_database}"; fi
  if [[ -n "${preserved_clickhouse_user}" ]]; then WEBONE_CLICKHOUSE_USER="${preserved_clickhouse_user}"; fi
  if [[ -n "${preserved_clickhouse_password}" ]]; then WEBONE_CLICKHOUSE_PASSWORD="${preserved_clickhouse_password}"; fi
  if [[ -n "${preserved_clickhouse_tables}" ]]; then CLICKHOUSE_TABLES="${preserved_clickhouse_tables}"; fi
  if [[ -n "${preserved_mysql_host}" ]]; then WEBONE_MYSQL_HOST="${preserved_mysql_host}"; fi
  if [[ -n "${preserved_mysql_port}" ]]; then WEBONE_MYSQL_PORT="${preserved_mysql_port}"; fi
  if [[ -n "${preserved_mysql_user}" ]]; then WEBONE_MYSQL_USER="${preserved_mysql_user}"; fi
  if [[ -n "${preserved_mysql_password}" ]]; then WEBONE_MYSQL_PASSWORD="${preserved_mysql_password}"; fi
  if [[ -n "${preserved_policy_database}" ]]; then WEBONE_POLICY_MYSQL_DATABASE="${preserved_policy_database}"; fi
  if [[ -n "${preserved_identity_database}" ]]; then WEBONE_IDENTITY_MYSQL_DATABASE="${preserved_identity_database}"; fi
  if [[ -n "${preserved_policy_tables}" ]]; then MYSQL_POLICY_TABLES="${preserved_policy_tables}"; fi
  if [[ -n "${preserved_identity_tables}" ]]; then MYSQL_IDENTITY_TABLES="${preserved_identity_tables}"; fi
}

require_cmd() {
  local name="$1"
  if ! command -v "${name}" >/dev/null 2>&1; then
    echo "missing required command: ${name}" >&2
    exit 1
  fi
}

require_cmd docker

# ECS1 targets: Redis, Kafka, ClickHouse, Policy MySQL.
if [[ "${RESET_REDIS}" == "1" || "${RESET_KAFKA}" == "1" || "${RESET_CLICKHOUSE}" == "1" || "${RESET_POLICY_MYSQL}" == "1" ]]; then
  require_file "${ECS1_ENV}"
  load_env_file "${ECS1_ENV}"
  # 快照 ECS1 提供的 policy MySQL 连接参数,避免随后 source ECS2 env 时被同名变量覆盖。
  ECS1_ECS1_VPC_IP="${WEBONE_ECS1_VPC_IP-}"
  ECS1_ECS1_PRIVATE_IP="${WEBONE_ECS1_PRIVATE_IP-}"
  ECS1_REDIS_PORT="${WEBONE_REDIS_PORT-}"
  ECS1_KAFKA_PORT="${WEBONE_KAFKA_PORT-}"
  POLICY_MYSQL_VPC_PORT="${WEBONE_POLICY_MYSQL_VPC_PORT-}"
  POLICY_MYSQL_DATABASE="${WEBONE_POLICY_MYSQL_DATABASE-}"
  POLICY_MYSQL_USER="${WEBONE_POLICY_MYSQL_USER-}"
  POLICY_MYSQL_PASSWORD="${WEBONE_POLICY_MYSQL_PASSWORD-}"
  ECS1_CLICKHOUSE_CONTAINER="${WEBONE_CLICKHOUSE_CONTAINER-}"
  ECS1_CLICKHOUSE_DATABASE="${WEBONE_CLICKHOUSE_DATABASE-}"
  ECS1_CLICKHOUSE_USER="${WEBONE_CLICKHOUSE_USER-}"
  ECS1_CLICKHOUSE_PASSWORD="${WEBONE_CLICKHOUSE_PASSWORD-}"
fi
# ECS2 targets: MinIO, Identity MySQL.
if [[ "${RESET_MINIO}" == "1" || "${RESET_IDENTITY_MYSQL}" == "1" ]]; then
  require_file "${ECS2_ENV}"
  load_env_file "${ECS2_ENV}"
  ECS2_MINIO_HOST="${WEBONE_ECS2_MINIO_HOST-}"
  ECS2_MINIO_API_PORT="${WEBONE_MINIO_API_PORT-}"
  ECS2_MINIO_ROOT_USER="${WEBONE_MINIO_ROOT_USER-}"
  ECS2_MINIO_ROOT_PASSWORD="${WEBONE_MINIO_ROOT_PASSWORD-}"
  ECS2_OBJECT_BUCKET="${WEBONE_OBJECT_BUCKET-}"
  IDENTITY_MYSQL_HOST="${WEBONE_MYSQL_HOST-}"
  IDENTITY_MYSQL_PORT="${WEBONE_MYSQL_PORT-}"
  IDENTITY_MYSQL_USER="${WEBONE_MYSQL_USER-}"
  IDENTITY_MYSQL_PASSWORD="${WEBONE_MYSQL_PASSWORD-}"
  IDENTITY_MYSQL_DATABASE="${WEBONE_IDENTITY_MYSQL_DATABASE-}"
fi

# ── ECS1 targets defaults ──
WEBONE_ECS1_PRIVATE_IP="${ECS1_ECS1_PRIVATE_IP:-localhost}"
WEBONE_REDIS_PORT="${ECS1_REDIS_PORT:-6379}"
WEBONE_KAFKA_PORT="${ECS1_KAFKA_PORT:-9092}"
WEBONE_CLICKHOUSE_CONTAINER="${ECS1_CLICKHOUSE_CONTAINER:-webone-clickhouse}"
WEBONE_CLICKHOUSE_DATABASE="${ECS1_CLICKHOUSE_DATABASE:-webone_observability}"
WEBONE_CLICKHOUSE_USER="${ECS1_CLICKHOUSE_USER:-webone}"
WEBONE_CLICKHOUSE_PASSWORD="${ECS1_CLICKHOUSE_PASSWORD-}"
if [[ "${RESET_CLICKHOUSE}" == "1" && -z "${WEBONE_CLICKHOUSE_PASSWORD}" ]]; then
  echo "set WEBONE_CLICKHOUSE_PASSWORD in deploy/.env.ecs1 before resetting ClickHouse" >&2
  exit 1
fi

# Policy MySQL 在 ECS1,只绑 ECS1 VPC IP。脚本在 ECS1 上跑时用该 VPC IP 直连
# (docker run 的 reset 容器无法用 127.0.0.1 访问宿主机发布端口)。
POLICY_MYSQL_HOST="${POLICY_MYSQL_HOST:-${ECS1_ECS1_VPC_IP:-127.0.0.1}}"
POLICY_MYSQL_PORT="${POLICY_MYSQL_VPC_PORT:-3306}"
POLICY_MYSQL_USER="${POLICY_MYSQL_USER:-webone}"
POLICY_MYSQL_PASSWORD="${POLICY_MYSQL_PASSWORD-}"
POLICY_MYSQL_DATABASE="${POLICY_MYSQL_DATABASE:-webone_policy}"
if [[ "${RESET_POLICY_MYSQL}" == "1" && -z "${POLICY_MYSQL_PASSWORD}" ]]; then
  echo "set WEBONE_POLICY_MYSQL_PASSWORD in deploy/.env.ecs1 before resetting Policy MySQL" >&2
  exit 1
fi

# ── ECS2 targets defaults ──
WEBONE_ECS2_MINIO_HOST="${ECS2_MINIO_HOST:-localhost}"
WEBONE_MINIO_API_PORT="${ECS2_MINIO_API_PORT:-9000}"
WEBONE_MINIO_ROOT_USER="${ECS2_MINIO_ROOT_USER:-root}"
WEBONE_MINIO_ROOT_PASSWORD="${ECS2_MINIO_ROOT_PASSWORD-}"
WEBONE_OBJECT_BUCKET="${ECS2_OBJECT_BUCKET:-webone}"
if [[ "${RESET_MINIO}" == "1" && -z "${WEBONE_MINIO_ROOT_PASSWORD}" ]]; then
  echo "set WEBONE_MINIO_ROOT_PASSWORD in deploy/.env.ecs2 before resetting MinIO" >&2
  exit 1
fi

IDENTITY_MYSQL_HOST="${IDENTITY_MYSQL_HOST:-localhost}"
IDENTITY_MYSQL_PORT="${IDENTITY_MYSQL_PORT:-3306}"
IDENTITY_MYSQL_USER="${IDENTITY_MYSQL_USER:-webone}"
IDENTITY_MYSQL_PASSWORD="${IDENTITY_MYSQL_PASSWORD-}"
IDENTITY_MYSQL_DATABASE="${IDENTITY_MYSQL_DATABASE:-webone_indentity}"
if [[ "${RESET_IDENTITY_MYSQL}" == "1" && -z "${IDENTITY_MYSQL_PASSWORD}" ]]; then
  echo "set WEBONE_MYSQL_PASSWORD in deploy/.env.ecs2 before resetting Identity MySQL" >&2
  exit 1
fi

KAFKA_TOPICS="${KAFKA_TOPICS:-fetch_tasks crawl_results domain_feedback cleaner_seed_candidate cleaner_seed_freshness}"
CLICKHOUSE_TABLES="${CLICKHOUSE_TABLES:-service_logs domain_quality_metrics}"
MYSQL_POLICY_TABLES="${MYSQL_POLICY_TABLES:-seed_url domain_policy}"
MYSQL_IDENTITY_TABLES="${MYSQL_IDENTITY_TABLES:-identity_leases identity_sessions identities fingerprint_profiles proxies accounts}"

require_identifier() {
  local name="$1"
  local value="$2"
  if [[ ! "${value}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "invalid ${name}: ${value}" >&2
    exit 2
  fi
}

require_container_name() {
  local value="$1"
  if [[ ! "${value}" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]]; then
    echo "invalid container name: ${value}" >&2
    exit 2
  fi
}

reset_redis() {
  echo "reset redis: ${WEBONE_ECS1_PRIVATE_IP}:${WEBONE_REDIS_PORT}"
  docker run --rm redis:7-alpine \
    redis-cli -h "${WEBONE_ECS1_PRIVATE_IP}" -p "${WEBONE_REDIS_PORT}" FLUSHDB
}

reset_kafka() {
  echo "reset kafka topics on ${WEBONE_ECS1_PRIVATE_IP}:${WEBONE_KAFKA_PORT}: ${KAFKA_TOPICS}"
  for topic in ${KAFKA_TOPICS}; do
    docker run --rm --entrypoint rpk redpandadata/redpanda:latest \
      -X "brokers=${WEBONE_ECS1_PRIVATE_IP}:${WEBONE_KAFKA_PORT}" topic delete "${topic}" || true
  done
  for topic in ${KAFKA_TOPICS}; do
    docker run --rm --entrypoint rpk redpandadata/redpanda:latest \
      -X "brokers=${WEBONE_ECS1_PRIVATE_IP}:${WEBONE_KAFKA_PORT}" topic create "${topic}" || true
  done
}

reset_minio() {
  local endpoint="http://${WEBONE_ECS2_MINIO_HOST}:${WEBONE_MINIO_API_PORT}"
  echo "reset minio bucket: ${endpoint}/${WEBONE_OBJECT_BUCKET}"
  docker run --rm --entrypoint /bin/sh minio/mc:latest -c "
    set -e
    mc alias set webone-reset '${endpoint}' '${WEBONE_MINIO_ROOT_USER}' '${WEBONE_MINIO_ROOT_PASSWORD}' >/dev/null
    mc mb --ignore-existing 'webone-reset/${WEBONE_OBJECT_BUCKET}'
    mc rm --recursive --force 'webone-reset/${WEBONE_OBJECT_BUCKET}' || true
    mc anonymous set none 'webone-reset/${WEBONE_OBJECT_BUCKET}'
  "
}

reset_clickhouse() {
  require_identifier "ClickHouse database" "${WEBONE_CLICKHOUSE_DATABASE}"
  require_container_name "${WEBONE_CLICKHOUSE_CONTAINER}"

  if ! docker inspect "${WEBONE_CLICKHOUSE_CONTAINER}" >/dev/null 2>&1; then
    echo "ClickHouse container not found: ${WEBONE_CLICKHOUSE_CONTAINER}" >&2
    echo "run this script on ECS1 or start the local ClickHouse container first" >&2
    exit 1
  fi

  local query=""
  local table
  for table in ${CLICKHOUSE_TABLES}; do
    require_identifier "ClickHouse table" "${table}"
    query+="TRUNCATE TABLE IF EXISTS ${WEBONE_CLICKHOUSE_DATABASE}.${table};"
  done

  echo "reset clickhouse: container=${WEBONE_CLICKHOUSE_CONTAINER} database=${WEBONE_CLICKHOUSE_DATABASE}"
  docker exec "${WEBONE_CLICKHOUSE_CONTAINER}" \
    clickhouse-client \
      --user "${WEBONE_CLICKHOUSE_USER}" \
      --password "${WEBONE_CLICKHOUSE_PASSWORD}" \
      --multiquery \
      --query "${query}"
}

# build_truncate_query 生成对指定库、指定表列表的幂等 TRUNCATE 语句。
build_truncate_query() {
  local database="$1"
  shift
  local query="SET FOREIGN_KEY_CHECKS=0;"
  local table qualified_table
  for table in "$@"; do
    require_identifier "MySQL table" "${table}"
    qualified_table="\`${database}\`.\`${table}\`"
    query+="SET @reset_sql=IF(EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema='${database}' AND table_name='${table}'),'TRUNCATE TABLE ${qualified_table}','DO 0');"
    query+="PREPARE reset_stmt FROM @reset_sql;EXECUTE reset_stmt;DEALLOCATE PREPARE reset_stmt;"
  done
  query+="SET FOREIGN_KEY_CHECKS=1;"
  printf '%s' "${query}"
}

run_mysql_reset() {
  local host="$1" port="$2" user="$3" password="$4" query="$5"
  docker run --rm \
    -e MYSQL_PWD="${password}" \
    mysql:8.4 \
    mysql \
      --protocol=TCP \
      --host="${host}" \
      --port="${port}" \
      --user="${user}" \
      --execute="${query}"
}

reset_policy_mysql() {
  require_identifier "Policy Controller MySQL database" "${POLICY_MYSQL_DATABASE}"
  # shellcheck disable=SC2086
  local query
  query="$(build_truncate_query "${POLICY_MYSQL_DATABASE}" ${MYSQL_POLICY_TABLES})"
  echo "reset policy mysql: ${POLICY_MYSQL_HOST}:${POLICY_MYSQL_PORT} database=${POLICY_MYSQL_DATABASE} tables=${MYSQL_POLICY_TABLES}"
  run_mysql_reset "${POLICY_MYSQL_HOST}" "${POLICY_MYSQL_PORT}" "${POLICY_MYSQL_USER}" "${POLICY_MYSQL_PASSWORD}" "${query}"
}

reset_identity_mysql() {
  require_identifier "Identity MySQL database" "${IDENTITY_MYSQL_DATABASE}"
  # shellcheck disable=SC2086
  local query
  query="$(build_truncate_query "${IDENTITY_MYSQL_DATABASE}" ${MYSQL_IDENTITY_TABLES})"
  echo "reset identity mysql: ${IDENTITY_MYSQL_HOST}:${IDENTITY_MYSQL_PORT} database=${IDENTITY_MYSQL_DATABASE} tables=${MYSQL_IDENTITY_TABLES}"
  run_mysql_reset "${IDENTITY_MYSQL_HOST}" "${IDENTITY_MYSQL_PORT}" "${IDENTITY_MYSQL_USER}" "${IDENTITY_MYSQL_PASSWORD}" "${query}"
}

if [[ "${RESET_REDIS}" == "1" ]]; then
  reset_redis
fi
if [[ "${RESET_KAFKA}" == "1" ]]; then
  reset_kafka
fi
if [[ "${RESET_MINIO}" == "1" ]]; then
  reset_minio
fi
if [[ "${RESET_CLICKHOUSE}" == "1" ]]; then
  reset_clickhouse
fi
if [[ "${RESET_POLICY_MYSQL}" == "1" ]]; then
  reset_policy_mysql
fi
if [[ "${RESET_IDENTITY_MYSQL}" == "1" ]]; then
  reset_identity_mysql
fi

echo "reset complete"
