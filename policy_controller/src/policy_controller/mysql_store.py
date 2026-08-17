"""MySQL-backed Policy Controller store."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from typing import Any

from policy_controller.models import (
    DomainPolicy,
    SeedPolicy,
)


SEED_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS seed_url (
  url_hash VARCHAR(64) PRIMARY KEY,
  normalized_url TEXT NOT NULL,
  domain VARCHAR(255) NOT NULL,
  revisit_interval_seconds DOUBLE NOT NULL,
  next_fetch_at DOUBLE NOT NULL,
  last_fetch_at DOUBLE NULL,
  last_feedback_window_end_ms BIGINT NOT NULL DEFAULT 0,
  created_at DOUBLE NOT NULL,
  updated_at DOUBLE NOT NULL,
  KEY idx_seed_due (next_fetch_at),
  KEY idx_seed_domain (domain)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


DOMAIN_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS domain_policy (
  domain VARCHAR(255) PRIMARY KEY,
  weight DOUBLE NOT NULL,
  qps DOUBLE NOT NULL,
  token_bucket_cap DOUBLE NOT NULL,
  quality_factor DOUBLE NOT NULL DEFAULT 1.0,
  qps_multiplier DOUBLE NOT NULL,
  last_feedback_window_end_ms BIGINT NOT NULL DEFAULT 0,
  last_quality_feedback_window_end_ms BIGINT NOT NULL DEFAULT 0,
  last_transport_feedback_window_end_ms BIGINT NOT NULL DEFAULT 0,
  created_at DOUBLE NOT NULL,
  updated_at DOUBLE NOT NULL,
  KEY idx_domain_feedback_window (last_feedback_window_end_ms),
  KEY idx_domain_quality_feedback_window (last_quality_feedback_window_end_ms),
  KEY idx_domain_transport_feedback_window (last_transport_feedback_window_end_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

DOMAIN_MIGRATION_COLUMNS = {
    "quality_factor": (
        "ALTER TABLE domain_policy ADD COLUMN quality_factor DOUBLE NOT NULL DEFAULT 1.0 "
        "AFTER token_bucket_cap"
    ),
    "last_quality_feedback_window_end_ms": (
        "ALTER TABLE domain_policy ADD COLUMN last_quality_feedback_window_end_ms "
        "BIGINT NOT NULL DEFAULT 0 AFTER last_feedback_window_end_ms"
    ),
    "last_transport_feedback_window_end_ms": (
        "ALTER TABLE domain_policy ADD COLUMN last_transport_feedback_window_end_ms "
        "BIGINT NOT NULL DEFAULT 0 AFTER last_quality_feedback_window_end_ms"
    ),
}


class MySQLPolicyStore:
    """MySQL implementation of PolicyStore.

    The store owns schema bootstrap for the local deployment path. A dedicated
    migration system can take over these DDL statements later.
    """

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        initialize_schema: bool = True,
    ) -> None:
        self._connection_factory = connection_factory
        if initialize_schema:
            self.initialize_schema()

    @classmethod
    def from_config(
        cls,
        *,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str,
        charset: str = "utf8mb4",
        initialize_schema: bool = True,
    ) -> "MySQLPolicyStore":
        """Create a store from MySQL connection parameters."""

        def connect():
            import pymysql
            from pymysql.cursors import DictCursor

            return pymysql.connect(
                host=host,
                port=port,
                user=user,
                password=password,
                database=database,
                charset=charset,
                cursorclass=DictCursor,
                autocommit=False,
            )

        return cls(connect, initialize_schema=initialize_schema)

    def initialize_schema(self) -> None:
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(SEED_TABLE_SQL)
                cursor.execute(DOMAIN_TABLE_SQL)
                self._migrate_domain_schema(cursor)
                default = _domain_to_row(DomainPolicy(domain="*"))
                columns = list(default)
                placeholders = ", ".join(["%s"] * len(columns))
                cursor.execute(
                    f"INSERT IGNORE INTO domain_policy ({', '.join(columns)}) VALUES ({placeholders})",
                    tuple(default[column] for column in columns),
                )
            conn.commit()

    @staticmethod
    def _migrate_domain_schema(cursor) -> None:
        cursor.execute("SHOW COLUMNS FROM domain_policy")
        rows = cursor.fetchall()
        existing_columns = {
            str(row.get("Field") if isinstance(row, dict) else row[0])
            for row in rows
        }
        for column, statement in DOMAIN_MIGRATION_COLUMNS.items():
            if column not in existing_columns:
                cursor.execute(statement)
        cursor.execute(
            "UPDATE domain_policy SET last_transport_feedback_window_end_ms=last_feedback_window_end_ms "
            "WHERE last_transport_feedback_window_end_ms=0 AND last_feedback_window_end_ms>0"
        )

    def upsert_seed(self, seed: SeedPolicy) -> None:
        payload = _seed_to_row(seed)
        columns = list(payload)
        placeholders = ", ".join(["%s"] * len(columns))
        updates = ", ".join(
            f"{column}=VALUES({column})"
            for column in columns
            if column != "url_hash"
        )
        sql = (
            f"INSERT INTO seed_url ({', '.join(columns)}) "
            f"VALUES ({placeholders}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        )
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, tuple(payload[column] for column in columns))
            conn.commit()

    def get_seed(self, url_hash: str) -> SeedPolicy | None:
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT * FROM seed_url WHERE url_hash=%s", (url_hash,))
                row = cursor.fetchone()
        return None if row is None else _seed_from_row(row)

    def list_due_seeds(self, now: float, limit: int) -> list[SeedPolicy]:
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT * FROM seed_url
                    WHERE next_fetch_at<=%s
                    ORDER BY next_fetch_at ASC, domain ASC, url_hash ASC
                    LIMIT %s
                    """,
                    (now, limit),
                )
                rows = cursor.fetchall()
        return [_seed_from_row(row) for row in rows]

    def schedule_seed_revisit(
        self,
        url_hash: str,
        *,
        expected_next_fetch_at: float,
        next_fetch_at: float,
        updated_at: float,
    ) -> bool:
        """Advance a seed after it is written to Frontier without overwriting newer feedback."""

        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    UPDATE seed_url
                    SET next_fetch_at=%s,
                        updated_at=%s
                    WHERE url_hash=%s
                      AND next_fetch_at=%s
                    """,
                    (next_fetch_at, updated_at, url_hash, expected_next_fetch_at),
                )
                updated = cursor.rowcount == 1
            conn.commit()
        return updated

    def upsert_domain_policy(self, policy: DomainPolicy) -> None:
        payload = _domain_to_row(policy)
        columns = list(payload)
        placeholders = ", ".join(["%s"] * len(columns))
        updates = ", ".join(
            f"{column}=VALUES({column})"
            for column in columns
            if column != "domain"
        )
        sql = (
            f"INSERT INTO domain_policy ({', '.join(columns)}) "
            f"VALUES ({placeholders}) "
            f"ON DUPLICATE KEY UPDATE {updates}"
        )
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, tuple(payload[column] for column in columns))
            conn.commit()

    def get_domain_policy(self, domain: str) -> DomainPolicy | None:
        with self._connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT * FROM domain_policy WHERE domain=%s", (domain,))
                row = cursor.fetchone()
        return None if row is None else _domain_from_row(row)

    @contextmanager
    def _connection(self):
        conn = self._connection_factory()
        try:
            yield conn
        finally:
            conn.close()


def _seed_to_row(seed: SeedPolicy) -> dict[str, object]:
    return {
        "url_hash": seed.url_hash,
        "normalized_url": seed.normalized_url,
        "domain": seed.domain,
        "revisit_interval_seconds": seed.revisit_interval_seconds,
        "next_fetch_at": seed.next_fetch_at,
        "last_fetch_at": seed.last_fetch_at,
        "last_feedback_window_end_ms": seed.last_feedback_window_end_ms,
        "created_at": seed.created_at,
        "updated_at": seed.updated_at,
    }


def _seed_from_row(row: dict[str, Any]) -> SeedPolicy:
    return SeedPolicy(
        url_hash=str(row["url_hash"]),
        normalized_url=str(row["normalized_url"]),
        domain=str(row["domain"]),
        revisit_interval_seconds=float(row["revisit_interval_seconds"]),
        next_fetch_at=float(row["next_fetch_at"]),
        last_fetch_at=_optional_float(row.get("last_fetch_at")),
        last_feedback_window_end_ms=int(row["last_feedback_window_end_ms"]),
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
    )


def _domain_to_row(policy: DomainPolicy) -> dict[str, object]:
    return {
        "domain": policy.domain,
        "weight": policy.weight,
        "qps": policy.qps,
        "token_bucket_cap": policy.token_bucket_cap,
        "quality_factor": policy.quality_factor,
        "qps_multiplier": policy.qps_multiplier,
        "last_feedback_window_end_ms": policy.last_feedback_window_end_ms,
        "last_quality_feedback_window_end_ms": policy.last_quality_feedback_window_end_ms,
        "last_transport_feedback_window_end_ms": policy.last_transport_feedback_window_end_ms,
        "created_at": policy.created_at,
        "updated_at": policy.updated_at,
    }


def _domain_from_row(row: dict[str, Any]) -> DomainPolicy:
    return DomainPolicy(
        domain=str(row["domain"]),
        weight=float(row["weight"]),
        qps=float(row["qps"]),
        token_bucket_cap=float(row["token_bucket_cap"]),
        quality_factor=float(row.get("quality_factor", 1.0)),
        qps_multiplier=float(row["qps_multiplier"]),
        last_quality_feedback_window_end_ms=int(row.get("last_quality_feedback_window_end_ms", 0)),
        last_transport_feedback_window_end_ms=int(
            row.get("last_transport_feedback_window_end_ms", row.get("last_feedback_window_end_ms", 0))
        ),
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
    )


def _optional_float(value: object) -> float | None:
    return None if value is None else float(value)
