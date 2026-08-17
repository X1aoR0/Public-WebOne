#!/usr/bin/env bash
set -euo pipefail

require_identifier() {
  local name="$1"
  local value="$2"
  if [[ ! "${value}" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "invalid ${name}: ${value}" >&2
    exit 1
  fi
}

require_identifier "MySQL user" "${MYSQL_USER}"
require_identifier "Policy Controller database" "${WEBONE_POLICY_MYSQL_DATABASE}"
require_identifier "Identity database" "${WEBONE_IDENTITY_MYSQL_DATABASE}"

mysql --protocol=socket --user=root -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CREATE DATABASE IF NOT EXISTS \`${WEBONE_POLICY_MYSQL_DATABASE}\`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE DATABASE IF NOT EXISTS \`${WEBONE_IDENTITY_MYSQL_DATABASE}\`
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
GRANT ALL PRIVILEGES ON \`${WEBONE_POLICY_MYSQL_DATABASE}\`.* TO '${MYSQL_USER}'@'%';
GRANT ALL PRIVILEGES ON \`${WEBONE_IDENTITY_MYSQL_DATABASE}\`.* TO '${MYSQL_USER}'@'%';
FLUSH PRIVILEGES;
SQL
