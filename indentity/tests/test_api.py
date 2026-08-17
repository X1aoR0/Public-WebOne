from __future__ import annotations

import json
import threading
from http.server import ThreadingHTTPServer
from unittest.mock import Mock

import requests

from indentity.api.server import make_handler
from indentity.models import (
    Identity,
    IdentityLease,
    LeaseStatus,
    Proxy,
    ProxyReservation,
    UpstreamProxyPayload,
)
from indentity.service import IdentityService
from indentity.storage import IdentityRepository


def test_add_identity_http_api() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        response = requests.post(
            f"http://127.0.0.1:{server.server_port}/v1/add_identity",
            json={
                "identity_id": "zhihu-added-001",
                "site_key": "zhihu",
                "account_id": "account-added-001",
                "credential_json": json.dumps({"username": "demo"}),
                "proxy_id": "proxy-001",
                "fingerprint_profile_json": json.dumps({"schema_version": 1}),
                "session_json": json.dumps({"cookies": [], "origins": []}),
            },
            timeout=5,
        )

        assert response.status_code == 201
        assert response.json()["identity_id"] == "zhihu-added-001"
        assert repository.create_identity.call_args.args[0].identity_id == "zhihu-added-001"
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_http_api_requires_bearer_token_when_configured() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service, api_token="secret-token"))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        unauthorized = requests.post(
            f"http://127.0.0.1:{server.server_port}/v1/add_proxies",
            json={
                "proxies": [
                    {
                        "name": "proxy-a",
                        "type": "trojan",
                        "server": "proxy.example.com",
                        "port": 443,
                    }
                ],
            },
            timeout=5,
        )
        authorized = requests.post(
            f"http://127.0.0.1:{server.server_port}/v1/add_proxies",
            json={
                "proxies": [
                    {
                        "name": "proxy-a",
                        "type": "trojan",
                        "server": "proxy.example.com",
                        "port": 443,
                    }
                ],
            },
            headers={"authorization": "Bearer secret-token"},
            timeout=5,
        )

        assert unauthorized.status_code == 401
        assert unauthorized.json()["error"] == "unauthorized"
        assert authorized.status_code == 201
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_health_endpoint_is_unauthenticated() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service, api_token="secret-token"))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        response = requests.get(
            f"http://127.0.0.1:{server.server_port}/health",
            timeout=5,
        )

        assert response.status_code == 200
        assert response.json() == {"status": "ok", "service": "identity"}
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_add_proxies_http_api() -> None:
    repository = Mock(spec=IdentityRepository)
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        response = requests.post(
            f"http://127.0.0.1:{server.server_port}/v1/add_proxies",
            json={
                "proxies": [
                    {
                        "name": "proxy-a",
                        "type": "trojan",
                        "server": "proxy.example.com",
                        "port": 443,
                    }
                ],
            },
            timeout=5,
        )

        assert response.status_code == 201
        assert response.json()["added"] == 1
        assert len(response.json()["proxy_ids"]) == 1
        repository.save_proxy.assert_called_once()
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_proxy_reserve_release_and_health_http_api() -> None:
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
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    try:
        reserve = requests.post(
            f"{base_url}/v1/reserve_proxy",
            json={"identity_id": "zhihu-001"},
            timeout=5,
        )
        release = requests.post(
            f"{base_url}/v1/release_proxy",
            json={
                "proxy_id": reserve.json()["proxy_id"],
                "identity_id": "zhihu-001",
            },
            timeout=5,
        )
        health = requests.post(
            f"{base_url}/v1/set_proxy_availability",
            json={"proxy_id": "proxy-001", "available": False},
            timeout=5,
        )

        assert reserve.status_code == 200
        assert reserve.json()["upstream_proxy"]["name"] == "proxy-a"
        assert release.json() == {"released": True}
        assert health.json() == {"updated": True}
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_acquire_lease_http_api_returns_direct_materials() -> None:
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
            '{"name":"proxy-a","type":"trojan",'
            '"server":"proxy.example.com","port":443,"extra":{}}'
        ),
    )
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        response = requests.post(
            f"http://127.0.0.1:{server.server_port}/v1/acquire_lease",
            json={"site_key": "zhihu", "owner_instance_id": "browser-001"},
            timeout=5,
        )

        assert response.status_code == 200
        assert response.json()["identity_id"] == "zhihu-001"
        assert response.json()["owner_instance_id"] == "browser-001"
        assert response.json()["upstream_proxy"]["name"] == "proxy-a"
        assert response.json()["fingerprint_profile_json"] == '{"schema_version":1}'
        assert response.json()["session_json"] == '{"cookies":[],"origins":[]}'
        assert "identity" not in response.json()
        assert "lease" not in response.json()
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_identity_http_api_acquire_status_release() -> None:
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
            '{"name":"proxy-a","type":"trojan",'
            '"server":"proxy.example.com","port":443,"extra":{}}'
        ),
    )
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
    repository.release_identity.return_value = True
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    try:
        acquire = requests.post(
            f"{base_url}/v1/acquire_identity",
            json={"site_key": "zhihu", "owner_instance_id": "browser-001"},
            timeout=5,
        )
        status = requests.get(
            f"{base_url}/v1/identities/zhihu-001/status",
            params={"owner_instance_id": "browser-001"},
            timeout=5,
        )
        release = requests.post(
            f"{base_url}/v1/release_identity",
            json={"identity_id": "zhihu-001", "owner_instance_id": "browser-001"},
            timeout=5,
        )

        assert acquire.status_code == 200
        assert acquire.json()["identity_id"] == "zhihu-001"
        assert status.json()["state"] == "active"
        assert release.json() == {"released": True}
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_lease_status_http_api_returns_identity_updated() -> None:
    repository = Mock(spec=IdentityRepository)
    repository.touch_lease.return_value = IdentityLease(
        lease_id="lease-001",
        identity_id="zhihu-001",
        owner_instance_id="browser-001",
        status=LeaseStatus.IDENTITY_UPDATED,
    )
    service = IdentityService(repository=repository)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        response = requests.get(
            f"http://127.0.0.1:{server.server_port}/v1/leases/lease-001",
            timeout=5,
        )

        assert response.status_code == 200
        assert response.json()["state"] == "identity_updated"
    finally:
        server.shutdown()
        thread.join(timeout=5)
