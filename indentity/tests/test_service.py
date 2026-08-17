from __future__ import annotations

from unittest.mock import Mock

from indentity.models import (
    AddIdentityRequest,
    AddProxiesRequest,
    Identity,
    ProxyHealthTarget,
    IdentityLease,
    LeaseStatus,
    Proxy,
    ProxyReservation,
    UpstreamProxyPayload,
)
from indentity.service import IdentityService
from indentity.service import IdentityOwnershipError
from indentity.storage import IdentityRepository


def test_acquire_browser_identity_returns_bundle_and_marks_occupied() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.acquire_available_identity.return_value = Identity(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
        status="occupied",
        owner_instance_id="browser-001",
    )
    repository.get_proxy.return_value = Proxy(
        proxy_id="proxy-001",
        proxy_json=(
            '{"name":"proxy-cn-sh-001","type":"trojan",'
            '"server":"proxy.example.com","port":443,"extra":{}}'
        ),
    )
    service = IdentityService(repository=repository)

    bundle = service.acquire_browser_identity(
        site_key="zhihu",
        owner_instance_id="browser-001",
    )

    assert bundle.identity_id == "zhihu-001"
    assert bundle.site_key == "zhihu"
    assert bundle.upstream_proxy.name == "proxy-cn-sh-001"
    assert bundle.upstream_proxy.type == "trojan"
    assert bundle.fingerprint_profile_json == '{"schema_version":1}'
    assert bundle.session_json == '{"cookies":[],"origins":[]}'
    assert bundle.owner_instance_id == "browser-001"
    repository.acquire_available_identity.assert_called_once_with(
        "zhihu",
        owner_instance_id="browser-001",
    )
    repository.save_lease.assert_not_called()


def test_release_browser_identity_checks_owner() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.release_identity.return_value = True
    service = IdentityService(repository=repository)

    service.release_browser_identity(
        identity_id="zhihu-001",
        owner_instance_id="browser-001",
    )

    repository.release_identity.assert_called_once_with(
        identity_id="zhihu-001",
        owner_instance_id="browser-001",
    )


def test_release_browser_identity_rejects_wrong_owner() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.release_identity.return_value = False
    service = IdentityService(repository=repository)

    try:
        service.release_browser_identity(
            identity_id="zhihu-001",
            owner_instance_id="browser-002",
        )
    except IdentityOwnershipError:
        pass
    else:  # pragma: no cover - assertion branch
        raise AssertionError("expected IdentityOwnershipError")


def test_get_identity_status_refreshes_identity_heartbeat() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.touch_identity.return_value = Identity(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
        status="occupied",
        owner_instance_id="browser-001",
    )
    service = IdentityService(repository=repository)

    assert service.get_identity_status(
        identity_id="zhihu-001",
        owner_instance_id="browser-001",
    ) == {
        "identity_id": "zhihu-001",
        "state": "active",
        "reason": "",
        "updated_at": "",
    }


def test_add_identity_persists_submitted_materials() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    request = _identity_request()

    identity = service.add_identity(request)

    assert identity.identity_id == "zhihu-001"
    repository.create_identity.assert_called_once_with(identity)
    assert identity.credential_json == '{"username":"demo"}'
    assert identity.fingerprint_profile_json == '{"schema_version":1}'
    assert identity.session_json == '{"cookies":[],"origins":[]}'


def test_proxy_reservation_lifecycle() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.reserve_available_proxy.return_value = ProxyReservation(
        proxy_id="proxy-001",
        upstream_proxy=UpstreamProxyPayload(
            name="proxy-a",
            type="trojan",
            server="proxy.example.com",
            port=443,
        ),
    )
    repository.release_proxy_reservation.return_value = True
    repository.set_proxy_availability.return_value = True
    service = IdentityService(repository=repository)

    reservation = service.reserve_proxy("zhihu-001")
    service.release_proxy(
        proxy_id=reservation.proxy_id,
        identity_id="zhihu-001",
    )
    service.set_proxy_availability(proxy_id="proxy-001", available=False)

    assert reservation.proxy_id == "proxy-001"
    reserve_call = repository.reserve_available_proxy.call_args
    assert reserve_call.kwargs["identity_id"] == "zhihu-001"
    repository.release_proxy_reservation.assert_called_once_with(
        proxy_id="proxy-001",
        identity_id="zhihu-001",
    )
    repository.set_proxy_availability.assert_called_once_with(
        proxy_id="proxy-001",
        available=False,
    )


def test_add_proxy_nodes_persists_each_proxy() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    request = AddProxiesRequest(
        proxies=(
            UpstreamProxyPayload(
                name="proxy-a",
                type="trojan",
                server="proxy-a.example.com",
                port=443,
            ),
            UpstreamProxyPayload(
                name="proxy-b",
                type="ss",
                server="proxy-b.example.com",
                port=8443,
                password="secret",
                cipher="aes-256-gcm",
            ),
        ),
    )

    result = service.add_proxy_nodes(request)

    assert result.added == 2
    assert len(result.proxy_ids) == 2
    assert repository.save_proxy.call_count == 2
    assert [call.args[0].proxy_id for call in repository.save_proxy.call_args_list] == list(
        result.proxy_ids
    )


def test_proxy_health_replaces_failed_proxy() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.list_proxy_health_targets.return_value = [
        ProxyHealthTarget(
            identity_id="zhihu-001",
            proxy_id="proxy-old",
            proxy_json='{"name":"old","type":"trojan","server":"old.example.com","port":443}',
        ),
        ProxyHealthTarget(
            identity_id="zhihu-002",
            proxy_id="proxy-ok",
            proxy_json='{"name":"ok","type":"trojan","server":"ok.example.com","port":443}',
        ),
    ]
    repository.replace_identity_proxy.return_value = True
    service = IdentityService(repository=repository)

    result = service.check_proxy_health_once(lambda target: target.proxy_id == "proxy-ok")

    assert result.checked == 2
    assert result.healthy == 1
    assert result.replaced == 1
    assert result.unavailable == 0
    repository.replace_identity_proxy.assert_called_once_with(
        identity_id="zhihu-001",
        failed_proxy_id="proxy-old",
    )


def test_proxy_health_marks_unavailable_when_no_replacement() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.list_proxy_health_targets.return_value = [
        ProxyHealthTarget(
            identity_id="zhihu-001",
            proxy_id="proxy-old",
            proxy_json='{"name":"old","type":"trojan","server":"old.example.com","port":443}',
        )
    ]
    repository.replace_identity_proxy.return_value = False
    service = IdentityService(repository=repository)

    result = service.check_proxy_health_once(lambda _target: False)

    assert result.checked == 1
    assert result.healthy == 0
    assert result.replaced == 0
    assert result.unavailable == 1


def test_get_lease_status_reports_repository_state() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.touch_lease.return_value = IdentityLease(
        lease_id="lease-001",
        identity_id="zhihu-001",
        owner_instance_id="browser-001",
        status=LeaseStatus.IDENTITY_UPDATED,
    )
    service = IdentityService(repository=repository)

    assert service.get_lease_status("lease-001") == {
        "lease_id": "lease-001",
        "state": "identity_updated",
        "reason": "identity_updated",
    }


def _identity_request() -> AddIdentityRequest:
    return AddIdentityRequest(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        proxy_id="proxy-001",
        fingerprint_profile_json='{"schema_version":1}',
        session_json='{"cookies":[],"origins":[]}',
    )
