"""MySQL repository for the indentity control plane."""

from __future__ import annotations

from pathlib import Path
from threading import RLock
import time
from typing import Any, Protocol

from indentity.models import (
    Identity,
    IdentityLease,
    LeaseStatus,
    Proxy,
    ProxyHealthTarget,
    ProxyReservation,
    UpstreamProxyPayload,
)

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


class MySQLConnection(Protocol):
    """DB-API connection operations used by the repository."""

    def cursor(self): ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...


class MySQLIdentityRepository:
    """MySQL-backed repository using a synchronous DB-API connection.

    The implementation intentionally uses only the small DB-API surface that
    PyMySQL/mysqlclient expose, keeping the service layer independent from a
    concrete MySQL driver.
    """

    def __init__(self, connection: MySQLConnection) -> None:
        self.connection = connection
        self._lock = RLock()

    def save_proxy(self, proxy: Proxy) -> None:
        self._execute(
            """
            INSERT INTO proxies (
              proxy_id, proxy_json, status
            ) VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
              proxy_json=VALUES(proxy_json)
            """,
            (
                proxy.proxy_id,
                proxy.proxy_json,
                proxy.status,
            ),
        )

    def get_proxy(self, proxy_id: str) -> Proxy | None:
        row = self._fetch_one("SELECT * FROM proxies WHERE proxy_id=%s", (proxy_id,))
        if row is None:
            return None
        return Proxy(
            proxy_id=row["proxy_id"],
            proxy_json=row["proxy_json"],
            status=row["status"],
        )

    def reserve_available_proxy(
        self,
        *,
        identity_id: str,
    ) -> ProxyReservation | None:
        for attempt in range(3):
            try:
                return self._reserve_available_proxy_once(
                    identity_id=identity_id,
                )
            except Exception as exc:
                if _mysql_error_code(exc) not in {1205, 1213} or attempt == 2:
                    raise
                time.sleep(0.01 * (attempt + 1))
        raise AssertionError("unreachable")

    def _reserve_available_proxy_once(
        self,
        *,
        identity_id: str,
    ) -> ProxyReservation | None:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                # Reclaim stale CLI reservations in a short transaction so its
                # range locks cannot deadlock with selecting a fresh proxy.
                cursor.execute(
                    """
                    UPDATE proxies
                    SET status='available',
                        identity_id=NULL
                    WHERE status='reserved'
                      AND updated_at < NOW(6) - INTERVAL 2 HOUR
                    """
                )
                self.connection.commit()
                cursor.execute(
                    "SELECT identity_id FROM identities WHERE identity_id=%s",
                    (identity_id,),
                )
                if cursor.fetchone() is not None:
                    self.connection.commit()
                    raise ValueError(f"identity already exists: {identity_id}")
                cursor.execute(
                    """
                    SELECT * FROM proxies
                    WHERE status='reserved'
                      AND identity_id=%s
                    ORDER BY updated_at
                    LIMIT 1
                    FOR UPDATE
                    """,
                    (identity_id,),
                )
                existing = cursor.fetchone()
                if existing is not None:
                    data = _row_to_dict(cursor, existing)
                    self.connection.commit()
                    return ProxyReservation(
                        proxy_id=data["proxy_id"],
                        upstream_proxy=UpstreamProxyPayload.model_validate_json(data["proxy_json"]),
                    )
                cursor.execute(
                    """
                    SELECT * FROM proxies
                    WHERE status='available'
                    ORDER BY proxy_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                )
                row = cursor.fetchone()
                if row is None:
                    self.connection.commit()
                    return None
                data = _row_to_dict(cursor, row)
                cursor.execute(
                    """
                    UPDATE proxies
                    SET status='reserved',
                        identity_id=%s
                    WHERE proxy_id=%s AND status='available'
                    """,
                    (identity_id, data["proxy_id"]),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("failed to reserve selected proxy")
                self.connection.commit()
                return ProxyReservation(
                    proxy_id=data["proxy_id"],
                    upstream_proxy=UpstreamProxyPayload.model_validate_json(data["proxy_json"]),
                )
            except Exception as exc:
                self.connection.rollback()
                if _mysql_error_code(exc) == 1062:
                    cursor = self.connection.cursor()
                    cursor.execute(
                        """
                        SELECT * FROM proxies
                        WHERE status='reserved'
                          AND identity_id=%s
                        LIMIT 1
                        """,
                        (identity_id,),
                    )
                    row = cursor.fetchone()
                    self.connection.commit()
                    if row is not None:
                        data = _row_to_dict(cursor, row)
                        return ProxyReservation(
                            proxy_id=data["proxy_id"],
                            upstream_proxy=UpstreamProxyPayload.model_validate_json(
                                data["proxy_json"]
                            ),
                        )
                raise

    def release_proxy_reservation(self, *, proxy_id: str, identity_id: str) -> bool:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    UPDATE proxies
                    SET status='available',
                        identity_id=NULL
                    WHERE proxy_id=%s
                      AND status='reserved'
                      AND identity_id=%s
                    """,
                    (proxy_id, identity_id),
                )
                released = cursor.rowcount == 1
                self.connection.commit()
                return released
            except Exception:
                self.connection.rollback()
                raise

    def set_proxy_availability(self, *, proxy_id: str, available: bool) -> bool:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                if available:
                    cursor.execute(
                        """
                        UPDATE proxies
                        SET status=IF(
                          identity_id IS NULL,
                          'available',
                          'occupied'
                        )
                        WHERE proxy_id=%s AND status='unavailable'
                        """,
                        (proxy_id,),
                    )
                else:
                    cursor.execute(
                        """
                        UPDATE proxies
                        SET status='unavailable'
                        WHERE proxy_id=%s AND status IN ('available', 'occupied')
                        """,
                        (proxy_id,),
                    )
                updated = cursor.rowcount == 1
                self.connection.commit()
                return updated
            except Exception:
                self.connection.rollback()
                raise

    def list_proxy_health_targets(self) -> list[ProxyHealthTarget]:
        # 只检查available和occupied的代理，并且代理必须是 occupied
        rows = self._fetch_all(
            """
            SELECT identities.identity_id, proxies.proxy_id, proxies.proxy_json
            FROM identities
            JOIN proxies ON proxies.proxy_id=identities.proxy_id
            WHERE identities.status IN ('available', 'occupied')
              AND proxies.status='occupied'
            ORDER BY identities.identity_id
            """,
            (),
        )
        return [
            ProxyHealthTarget(
                identity_id=row["identity_id"],
                proxy_id=row["proxy_id"],
                proxy_json=row["proxy_json"],
            )
            for row in rows
        ]

    # 原子操作更换代理
    # identity_id 需要换代理的 identity
    # failed_proxy_id 健康检查刚刚判定失败的旧代理
    def replace_identity_proxy(self, *, identity_id: str, failed_proxy_id: str) -> bool:
        # 进程内上锁，防止 MySQL connection被抢占
        with self._lock:
            # 创建游标并进入事务
            cursor = self.connection.cursor()
            try:
                # 确认 identity 仍绑定失败代理
                # For Update 对 identity 行加排他锁
                cursor.execute(
                    """
                    SELECT proxy_id
                    FROM identities
                    WHERE identity_id=%s AND proxy_id=%s
                    FOR UPDATE
                    """,
                    (identity_id, failed_proxy_id),
                )
                # fetchone() 返回 None 表示identity状态不对
                if cursor.fetchone() is None:
                    # 结束事物
                    self.connection.commit()
                    return False
                # 选择一个可用代理，并锁住选中的代理行，直到当前事务结束
                cursor.execute(
                    """
                    SELECT proxy_id
                    FROM proxies
                    WHERE status='available'
                    ORDER BY proxy_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                )
                row = cursor.fetchone()
                # 没有可用的代理
                if row is None:
                    # 更新proxy-old.status = unavailable 和 zhihu-001.status = unavailable
                    cursor.execute(
                        "UPDATE proxies SET status='unavailable' WHERE proxy_id=%s",
                        (failed_proxy_id,),
                    )
                    cursor.execute(
                        "UPDATE identities SET status='unavailable' WHERE identity_id=%s",
                        (identity_id,),
                    )
                    # 提交事物
                    self.connection.commit()
                    return False
                # 转换成 {"proxy_id": "proxy-new"}
                replacement_proxy_id = _row_to_dict(cursor, row)["proxy_id"]
                # 标记代理已经坏掉，不能重新进入代理池
                # 清除它与 identity 的绑定
                cursor.execute(
                    "UPDATE proxies SET status='unavailable', identity_id=NULL WHERE proxy_id=%s",
                    (failed_proxy_id,),
                )
                # 占用新代理
                cursor.execute(
                    """
                    UPDATE proxies
                    SET status='occupied', identity_id=%s
                    WHERE proxy_id=%s AND status='available'
                    """,
                    (identity_id, replacement_proxy_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("failed to occupy replacement proxy")
                # 修改 identity 的代理指向
                cursor.execute(
                    """
                    UPDATE identities
                    SET proxy_id=%s
                    WHERE identity_id=%s AND proxy_id=%s
                    """,
                    (replacement_proxy_id, identity_id, failed_proxy_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("failed to update identity proxy")
                # 统一提交事物
                self.connection.commit()
                return True
            except Exception:
                self.connection.rollback()
                raise

    def create_identity(self, identity: Identity) -> None:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    SELECT status, identity_id
                    FROM proxies
                    WHERE proxy_id=%s
                    FOR UPDATE
                    """,
                    (identity.proxy_id,),
                )
                row = cursor.fetchone()
                if row is None:
                    raise ValueError(f"proxy not found: {identity.proxy_id}")
                proxy = _row_to_dict(cursor, row)
                if (
                    proxy["status"] != "reserved"
                    or proxy["identity_id"] != identity.identity_id
                ):
                    raise ValueError("proxy reservation does not match identity")

                cursor.execute(
                    """
                    INSERT INTO identities (
                      identity_id, site_key, account_id, credential_json,
                      proxy_id, fingerprint_profile_json, session_json,
                      status, owner_instance_id, created_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        identity.identity_id,
                        identity.site_key,
                        identity.account_id,
                        identity.credential_json,
                        identity.proxy_id,
                        identity.fingerprint_profile_json,
                        identity.session_json,
                        identity.status,
                        identity.owner_instance_id,
                        identity.created_at,
                    ),
                )
                cursor.execute(
                    """
                    UPDATE proxies
                    SET status='occupied'
                    WHERE proxy_id=%s
                      AND status='reserved'
                      AND identity_id=%s
                    """,
                    (identity.proxy_id, identity.identity_id),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("proxy reservation changed during identity creation")
                self.connection.commit()
            except Exception:
                self.connection.rollback()
                raise

    def acquire_available_identity(
        self,
        site_key: str,
        *,
        owner_instance_id: str,
    ) -> Identity | None:
        """Atomically mark one available identity as occupied and return it."""

        with self._lock:
            cursor = self.connection.cursor()
            normalized = site_key.strip().lower()
            try:
                cursor.execute(
                    """
                    SELECT identities.* FROM identities
                    JOIN proxies ON proxies.proxy_id=identities.proxy_id
                    WHERE identities.site_key=%s
                      AND identities.status='available'
                      AND proxies.status='occupied'
                    ORDER BY COALESCE(identities.heartbeat_at, identities.created_at),
                             identities.identity_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """,
                    (normalized,),
                )
                row = cursor.fetchone()
                if row is None:
                    self.connection.commit()
                    return None
                identity = _identity_from_row(_row_to_dict(cursor, row))
                cursor.execute(
                    """
                    UPDATE identities
                    SET status='occupied',
                        owner_instance_id=%s,
                        heartbeat_at=NOW(6),
                        updated_at=updated_at
                    WHERE identity_id=%s AND status='available'
                    """,
                    (owner_instance_id, identity.identity_id),
                )
                self.connection.commit()
                return identity.model_copy(
                    update={
                        "status": "occupied",
                        "owner_instance_id": owner_instance_id,
                    }
                )
            except Exception:
                self.connection.rollback()
                raise

    def get_identity(self, identity_id: str) -> Identity | None:
        row = self._fetch_one("SELECT * FROM identities WHERE identity_id=%s", (identity_id,))
        if row is None:
            return None
        return _identity_from_row(row)

    def release_identity(self, *, identity_id: str, owner_instance_id: str) -> bool:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    UPDATE identities
                    SET status='available',
                        owner_instance_id=NULL,
                        heartbeat_at=NOW(6),
                        updated_at=updated_at
                    WHERE identity_id=%s
                      AND owner_instance_id=%s
                      AND status='occupied'
                    """,
                    (identity_id, owner_instance_id),
                )
                released = cursor.rowcount == 1
                self.connection.commit()
                return released
            except Exception:
                self.connection.rollback()
                raise

    def touch_identity(self, *, identity_id: str, owner_instance_id: str) -> Identity | None:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    SELECT *
                    FROM identities
                    WHERE identity_id=%s
                      AND owner_instance_id=%s
                    FOR UPDATE
                    """,
                    (identity_id, owner_instance_id),
                )
                row = cursor.fetchone()
                if row is None:
                    self.connection.commit()
                    return None
                identity = _identity_from_row(_row_to_dict(cursor, row))
                cursor.execute(
                    """
                    UPDATE identities
                    SET heartbeat_at=NOW(6),
                        updated_at=updated_at
                    WHERE identity_id=%s
                      AND owner_instance_id=%s
                    """,
                    (identity_id, owner_instance_id),
                )
                self.connection.commit()
                return identity
            except Exception:
                self.connection.rollback()
                raise

    def save_lease(self, lease: IdentityLease) -> None:
        self._execute(
            """
            INSERT INTO identity_leases (
              lease_id, identity_id, owner_instance_id, heartbeat_at,
              created_at
            ) VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
              heartbeat_at=VALUES(heartbeat_at)
            """,
            (
                lease.lease_id,
                lease.identity_id,
                lease.owner_instance_id,
                lease.heartbeat_at,
                lease.created_at,
            ),
        )

    def touch_lease(self, lease_id: str) -> IdentityLease | None:
        with self._lock:
            cursor = self.connection.cursor()
            try:
                cursor.execute(
                    """
                    SELECT
                      identity_leases.*,
                      CASE
                        WHEN identities.identity_id IS NULL THEN 'unavailable'
                        WHEN identities.status='unavailable' THEN 'identity_unavailable'
                        WHEN identities.updated_at > identity_leases.created_at THEN 'identity_updated'
                        ELSE 'active'
                      END AS lease_state
                    FROM identity_leases
                    LEFT JOIN identities ON identities.identity_id=identity_leases.identity_id
                    WHERE identity_leases.lease_id=%s
                    FOR UPDATE
                    """,
                    (lease_id,),
                )
                row = cursor.fetchone()
                if row is None:
                    self.connection.commit()
                    return None
                data = _row_to_dict(cursor, row)
                cursor.execute(
                    "UPDATE identity_leases SET heartbeat_at=NOW(6) WHERE lease_id=%s",
                    (lease_id,),
                )
                cursor.execute(
                    """
                    UPDATE identities
                    SET heartbeat_at=NOW(6),
                        updated_at=updated_at
                    WHERE identity_id=%s
                    """,
                    (data["identity_id"],),
                )
                self.connection.commit()
                return IdentityLease(
                    lease_id=data["lease_id"],
                    identity_id=data["identity_id"],
                    owner_instance_id=data["owner_instance_id"],
                    heartbeat_at=data["heartbeat_at"],
                    created_at=data["created_at"],
                    status=data.get("lease_state", LeaseStatus.ACTIVE),
                )
            except Exception:
                self.connection.rollback()
                raise

    def _execute(self, sql: str, params: tuple[Any, ...]) -> None:
        with self._lock:
            cursor = self.connection.cursor()
            cursor.execute(sql, params)
            self.connection.commit()

    def _fetch_one(self, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        with self._lock:
            cursor = self.connection.cursor()
            cursor.execute(sql, params)
            row = cursor.fetchone()
            if row is None:
                return None
            return _row_to_dict(cursor, row)

    def _fetch_all(self, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        with self._lock:
            cursor = self.connection.cursor()
            cursor.execute(sql, params)
            return [_row_to_dict(cursor, row) for row in cursor.fetchall()]

def _load_schema() -> str:
    """Return the bundled MySQL schema text."""

    return SCHEMA_PATH.read_text(encoding="utf-8")


def initialize_schema(connection: MySQLConnection) -> None:
    """Initialize empty MySQL tables using the bundled schema.

    MySQL drivers generally do not allow multi-statement execution unless
    explicitly enabled, so split on statement delimiters in this controlled
    schema file.
    """

    _reject_legacy_schema(connection)
    statements = [
        statement.strip()
        for statement in _load_schema().split(";")
        if statement.strip()
    ]
    cursor = connection.cursor()
    try:
        for statement in statements:
            cursor.execute(statement)
        _ensure_identity_runtime_columns(cursor)
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def _ensure_identity_runtime_columns(cursor: Any) -> None:
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=DATABASE()
          AND TABLE_NAME='identities'
          AND COLUMN_NAME='owner_instance_id'
        """
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            "ALTER TABLE identities ADD COLUMN owner_instance_id VARCHAR(128) NULL AFTER status"
        )
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=DATABASE()
          AND TABLE_NAME='identities'
          AND COLUMN_NAME='heartbeat_at'
        """
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            "ALTER TABLE identities ADD COLUMN heartbeat_at DATETIME(6) NULL AFTER created_at"
        )
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA=DATABASE()
          AND TABLE_NAME='identities'
          AND INDEX_NAME='idx_identities_owner'
        """
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            "ALTER TABLE identities ADD KEY idx_identities_owner (owner_instance_id)"
        )
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA=DATABASE()
          AND TABLE_NAME='identities'
          AND INDEX_NAME='idx_identities_heartbeat'
        """
    )
    if cursor.fetchone()[0] == 0:
        cursor.execute(
            "ALTER TABLE identities ADD KEY idx_identities_heartbeat (heartbeat_at)"
        )


def _reject_legacy_schema(connection: MySQLConnection) -> None:
    cursor = connection.cursor()
    cursor.execute(
        """
        SELECT COLUMN_NAME
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=DATABASE()
          AND (
            (TABLE_NAME='accounts' AND COLUMN_NAME='credential_ref')
            OR (TABLE_NAME='proxies' AND COLUMN_NAME='endpoint_ref')
            OR (TABLE_NAME='fingerprint_profiles' AND COLUMN_NAME='profile_ref')
            OR (TABLE_NAME='session_artifacts' AND COLUMN_NAME='artifact_ref')
            OR TABLE_NAME IN ('accounts', 'fingerprint_profiles', 'identity_sessions')
          )
        """
    )
    if cursor.fetchone() is not None:
        raise RuntimeError(
            "legacy identity schema detected; recreate the identity database "
            "before starting this version"
        )
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.TABLES
        WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='proxies'
        """
    )
    if cursor.fetchone()[0] == 0:
        return
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA=DATABASE()
          AND TABLE_NAME='proxies'
          AND COLUMN_NAME IN (
            'status',
            'identity_id'
          )
        """
    )
    if cursor.fetchone()[0] != 2:
        raise RuntimeError(
            "incompatible proxy schema detected; recreate the identity database "
            "before starting this version"
        )


def connect_mysql(
    *,
    host: str = "127.0.0.1",
    port: int = 3306,
    user: str = "webone",
    password: str = "webone",
    database: str = "webone_indentity",
) -> MySQLConnection:
    """Create a PyMySQL connection from explicit parameters."""

    import pymysql

    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        charset="utf8mb4",
        autocommit=False,
        cursorclass=pymysql.cursors.Cursor,
    )


def _identity_from_row(row: dict[str, Any]) -> Identity:
    return Identity(
        identity_id=row["identity_id"],
        site_key=row["site_key"],
        account_id=row["account_id"],
        credential_json=row["credential_json"],
        proxy_id=row["proxy_id"],
        fingerprint_profile_json=row["fingerprint_profile_json"],
        session_json=row["session_json"],
        status=row["status"],
        owner_instance_id=row.get("owner_instance_id"),
        created_at=row["created_at"],
        heartbeat_at=row.get("heartbeat_at"),
        updated_at=row.get("updated_at"),
    )


def _row_to_dict(cursor: Any, row: Any) -> dict[str, Any]:
    if isinstance(row, dict):
        return row
    columns = [column[0] for column in cursor.description]
    return dict(zip(columns, row, strict=True))


def _mysql_error_code(error: Exception) -> int | None:
    return error.args[0] if error.args and isinstance(error.args[0], int) else None
