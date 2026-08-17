from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fetcher.identity.client import bundle_from_payload
from fetcher.identity import IdentityClient


def test_bundle_from_payload_exposes_identity_materials() -> None:
    payload = {
        "identity_id": "zhihu-001",
        "site_key": "zhihu",
        "owner_instance_id": "browser-001",
        "updated_at": "2026-08-12T12:00:00",
        "upstream_proxy": {
            "name": "proxy-cn-sh-001",
            "type": "trojan",
            "server": "proxy.example.com",
            "port": 443,
        },
        "fingerprint_profile_json": "{\"schema_version\":1}",
        "session_json": "{\"cookies\":[],\"origins\":[]}",
    }

    bundle = bundle_from_payload(payload)

    assert bundle.identity_id == "zhihu-001"
    assert bundle.site_key == "zhihu"
    assert bundle.owner_instance_id == "browser-001"
    assert bundle.updated_at == "2026-08-12T12:00:00"
    assert bundle.upstream_proxy["name"] == "proxy-cn-sh-001"
    assert bundle.fingerprint_profile_json == "{\"schema_version\":1}"
    assert bundle.session_json == "{\"cookies\":[],\"origins\":[]}"


def test_identity_client_acquires_checks_status_and_releases_identity() -> None:
    calls: list[tuple[str, str, str | None]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            calls.append(("POST", self.path, self.headers.get("authorization")))
            if self.path == "/v1/acquire_identity":
                body = json.dumps(
                    {
                        "identity_id": "zhihu-001",
                        "site_key": "zhihu",
                        "owner_instance_id": "browser-001",
                        "updated_at": "2026-08-12T12:00:00",
                        "upstream_proxy": {
                            "name": "proxy-cn-sh-001",
                            "type": "trojan",
                            "server": "proxy.example.com",
                            "port": 443,
                        },
                        "fingerprint_profile_json": "{\"schema_version\":1}",
                        "session_json": "{\"cookies\":[],\"origins\":[]}",
                    }
                ).encode()
            elif self.path == "/v1/release_identity":
                body = json.dumps({"released": True}).encode()
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            calls.append(("GET", self.path, self.headers.get("authorization")))
            body = json.dumps({"state": "active"}).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = IdentityClient(f"http://127.0.0.1:{server.server_port}", api_token="secret-token")

        bundle = client.acquire(site_key="zhihu", instance_id="browser-001")
        state = client.status(identity_id="zhihu-001", instance_id="browser-001")
        client.release(identity_id="zhihu-001", instance_id="browser-001")

        assert bundle.identity_id == "zhihu-001"
        assert state == "active"
        assert calls == [
            ("POST", "/v1/acquire_identity", "Bearer secret-token"),
            ("GET", "/v1/identities/zhihu-001/status?owner_instance_id=browser-001", "Bearer secret-token"),
            ("POST", "/v1/release_identity", "Bearer secret-token"),
        ]
    finally:
        server.shutdown()
        thread.join(timeout=5)
