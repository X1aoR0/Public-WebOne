from __future__ import annotations

import pytest
from pydantic import ValidationError

from indentity.models import (
    Identity,
    IdentityBundle,
    Proxy,
    UpstreamProxyPayload,
)


def test_identity_defaults_to_available() -> None:
    identity = Identity(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
    )

    assert identity.status == "available"
    assert identity.heartbeat_at is None


def test_identity_requires_non_empty_resource_ids() -> None:
    with pytest.raises(ValidationError):
        Identity(
            identity_id="",
            site_key="zhihu",
            account_id="account-001",
            credential_json='{"username":"demo"}',
            proxy_id="proxy-001",
            fingerprint_profile_json='{"schema_version":1}',
            session_json='{"cookies":[],"origins":[]}',
        )


def test_identity_bundle_serializes_direct_materials() -> None:
    identity = Identity(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
        status="available",
    )
    bundle = IdentityBundle(
        identity_id=identity.identity_id,
        site_key=identity.site_key,
        owner_instance_id="browser-001",
        upstream_proxy=UpstreamProxyPayload(
            name="proxy-cn-sh-001",
            type="trojan",
            server="proxy.example.com",
            port=443,
        ),
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
    )

    dumped = bundle.model_dump(mode="json")

    assert dumped["identity_id"] == "zhihu-001"
    assert dumped["owner_instance_id"] == "browser-001"
    assert dumped["upstream_proxy"]["name"] == "proxy-cn-sh-001"
    assert dumped["fingerprint_profile_json"] == '{"schema_version":1}'
    assert dumped["session_json"] == '{"cookies":[],"origins":[]}'


def test_identity_contains_submitted_credentials() -> None:
    identity = Identity(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"first"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
    )

    assert identity.credential_json == '{"username":"first"}'


def test_proxy_defaults_to_available() -> None:
    proxy = Proxy(
        proxy_id="proxy-001",
        proxy_json='{"name":"proxy-a","type":"trojan","server":"proxy.example.com","port":443}',
    )

    assert proxy.status == "available"
