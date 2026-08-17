-- WebOne Identity Service MySQL schema.

CREATE TABLE IF NOT EXISTS proxies (
  proxy_id VARCHAR(128) PRIMARY KEY,
  proxy_json LONGTEXT NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'available',
  identity_id VARCHAR(128) NULL,
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_proxies_identity (identity_id),
  KEY idx_proxies_status_updated_at (status, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS identities (
  identity_id VARCHAR(128) PRIMARY KEY,
  site_key VARCHAR(64) NOT NULL,
  account_id VARCHAR(128) NOT NULL,
  credential_json LONGTEXT NOT NULL,
  proxy_id VARCHAR(128) NOT NULL,
  fingerprint_profile_json LONGTEXT NOT NULL,
  session_json LONGTEXT NOT NULL,
  status VARCHAR(32) NOT NULL,
  owner_instance_id VARCHAR(128) NULL,
  created_at DATETIME(6) NOT NULL,
  heartbeat_at DATETIME(6) NULL,
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_identity_account_site (site_key, account_id),
  KEY idx_identities_site_status (site_key, status),
  KEY idx_identities_owner (owner_instance_id),
  KEY idx_identities_proxy (proxy_id),
  KEY idx_identities_heartbeat (heartbeat_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS identity_leases (
  lease_id VARCHAR(128) PRIMARY KEY,
  identity_id VARCHAR(128) NOT NULL,
  owner_instance_id VARCHAR(128) NOT NULL,
  heartbeat_at DATETIME(6) NOT NULL,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY idx_leases_identity (identity_id),
  KEY idx_leases_heartbeat (heartbeat_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
