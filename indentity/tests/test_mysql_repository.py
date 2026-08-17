from __future__ import annotations

from pathlib import Path


def test_identity_heartbeat_updates_preserve_identity_updated_at() -> None:
    source = Path("indentity/src/indentity/storage/mysql.py").read_text(encoding="utf-8")

    assert "heartbeat_at=NOW(6)" in source
    assert "updated_at=updated_at" in source
    assert "ORDER BY COALESCE(identities.heartbeat_at, identities.created_at)" in source
    assert "owner_instance_id=%s" in source
    assert "owner_instance_id=NULL" in source


def test_identity_schema_has_runtime_columns_for_reclaiming_stale_identities() -> None:
    schema = Path("indentity/src/indentity/storage/schema.sql").read_text(encoding="utf-8")

    assert "owner_instance_id VARCHAR(128) NULL" in schema
    assert "heartbeat_at DATETIME(6) NULL" in schema
    assert "KEY idx_identities_owner (owner_instance_id)" in schema
    assert "KEY idx_identities_heartbeat (heartbeat_at)" in schema
