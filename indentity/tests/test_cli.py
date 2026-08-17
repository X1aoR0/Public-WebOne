from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from indentity.cli_plugins import CapturedSession
from indentity.cli import _default_mihomo, _fetch_subscription_nodes, build_parser, main


def test_main_prints_help_without_command(capsys) -> None:
    exit_code = main([])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "Manage authenticated identities" in captured.out
    assert "add-proxies" in captured.out
    assert "add" in captured.out
    assert "serve" in captured.out


def test_serve_parser_exposes_proxy_health_options() -> None:
    parser = build_parser()
    args = parser.parse_args(["serve", "--disable-proxy-health"])

    assert args.command == "serve"
    assert args.disable_proxy_health is True
    assert args.proxy_health_interval_seconds == 300
    assert args.proxy_health_probe_url == "https://api.ipify.org"
    assert str(args.mihomo).endswith("mihomo")


def test_mihomo_path_can_be_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBONE_MIHOMO_PATH", "/opt/example/bin/mihomo")

    assert _default_mihomo() == Path("/opt/example/bin/mihomo")


@pytest.mark.parametrize("value", ["/tmp/subscription.yaml", "file:///tmp/subscription.yaml"])
def test_proxy_subscription_rejects_local_files(value: str) -> None:
    with pytest.raises(ValueError, match=r"HTTP\(S\)"):
        _fetch_subscription_nodes(value)


def test_add_command_submits_prepared_identity(tmp_path: Path, capsys) -> None:
    received: dict[str, dict] = {}
    auth_headers: list[str | None] = []
    paths: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            paths.append(self.path)
            auth_headers.append(self.headers.get("authorization"))
            length = int(self.headers["content-length"])
            payload = json.loads(self.rfile.read(length))
            received[self.path] = payload
            if self.path == "/v1/reserve_proxy":
                body = json.dumps(
                    {
                        "proxy_id": "proxy-001",
                        "upstream_proxy": {
                            "name": "proxy-a",
                            "type": "trojan",
                            "server": "proxy.example.com",
                            "port": 443,
                        },
                    }
                ).encode()
                self.send_response(200)
            else:
                body = json.dumps(
                    {
                        "identity_id": payload["identity_id"],
                        "site_key": payload["site_key"],
                        "status": "available",
                    }
                ).encode()
                self.send_response(201)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    credential = tmp_path / "credential.json"
    fingerprint = tmp_path / "fingerprint.json"
    session = tmp_path / "session.json"
    credential.write_text('{"username":"demo"}', encoding="utf-8")
    fingerprint.write_text('{"schema_version":1}', encoding="utf-8")
    session.write_text('{"cookies":[],"origins":[]}', encoding="utf-8")

    try:
        exit_code = main(
            [
                "add",
                "--service-url",
                f"http://127.0.0.1:{server.server_port}",
                "--identity-id",
                "zhihu-added-001",
                "--site-key",
                "zhihu",
                "--account-id",
                "account-added-001",
                "--credential-json",
                str(credential),
                "--fingerprint-json",
                str(fingerprint),
                "--session-json",
                str(session),
            ]
        )
    finally:
        server.shutdown()
        thread.join(timeout=5)

    identity_request = received["/v1/add_identity"]
    assert exit_code == 0
    assert paths == ["/v1/reserve_proxy", "/v1/add_identity"]
    assert auth_headers == [None, None]
    assert received["/v1/reserve_proxy"] == {"identity_id": "zhihu-added-001"}
    assert identity_request["identity_id"] == "zhihu-added-001"
    assert identity_request["proxy_id"] == "proxy-001"
    assert set(identity_request) == {
        "identity_id",
        "site_key",
        "account_id",
        "credential_json",
        "proxy_id",
        "fingerprint_profile_json",
        "session_json",
    }
    assert "upstream_proxy" not in identity_request
    assert identity_request["fingerprint_profile_json"] == '{"schema_version":1}'
    assert identity_request["session_json"] == '{"cookies":[],"origins":[]}'
    assert json.loads(capsys.readouterr().out)["status"] == "available"


def test_add_command_releases_proxy_when_identity_submission_fails(tmp_path: Path) -> None:
    paths: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            paths.append(self.path)
            length = int(self.headers["content-length"])
            self.rfile.read(length)
            if self.path == "/v1/reserve_proxy":
                body = json.dumps(
                    {
                        "proxy_id": "proxy-001",
                        "upstream_proxy": {
                            "name": "proxy-a",
                            "type": "trojan",
                            "server": "proxy.example.com",
                            "port": 443,
                        },
                    }
                ).encode()
                self.send_response(200)
            elif self.path == "/v1/release_proxy":
                body = b'{"released":true}'
                self.send_response(200)
            else:
                body = b'{"error":"failed"}'
                self.send_response(500)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    credential = tmp_path / "credential.json"
    fingerprint = tmp_path / "fingerprint.json"
    session = tmp_path / "session.json"
    credential.write_text('{"username":"demo"}', encoding="utf-8")
    fingerprint.write_text('{"schema_version":1}', encoding="utf-8")
    session.write_text('{"cookies":[],"origins":[]}', encoding="utf-8")
    try:
        with pytest.raises(Exception):
            main(
                [
                    "add",
                    "--service-url",
                    f"http://127.0.0.1:{server.server_port}",
                    "--identity-id",
                    "zhihu-failed-001",
                    "--site-key",
                    "zhihu",
                    "--account-id",
                    "account-failed-001",
                    "--credential-json",
                    str(credential),
                    "--fingerprint-json",
                    str(fingerprint),
                    "--session-json",
                    str(session),
                ]
            )
    finally:
        server.shutdown()
        thread.join(timeout=5)

    assert paths == ["/v1/reserve_proxy", "/v1/add_identity", "/v1/release_proxy"]


def test_add_command_sends_api_token_from_environment(tmp_path: Path, monkeypatch) -> None:
    auth_headers: list[str | None] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            auth_headers.append(self.headers.get("authorization"))
            length = int(self.headers["content-length"])
            payload = json.loads(self.rfile.read(length))
            if self.path == "/v1/reserve_proxy":
                body = json.dumps(
                    {
                        "proxy_id": "proxy-001",
                        "upstream_proxy": {
                            "name": "proxy-a",
                            "type": "trojan",
                            "server": "proxy.example.com",
                            "port": 443,
                        },
                    }
                ).encode()
                self.send_response(200)
            else:
                body = json.dumps(
                    {
                        "identity_id": payload["identity_id"],
                        "site_key": payload["site_key"],
                        "status": "available",
                    }
                ).encode()
                self.send_response(201)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    credential = tmp_path / "credential.json"
    fingerprint = tmp_path / "fingerprint.json"
    session = tmp_path / "session.json"
    credential.write_text('{"username":"demo"}', encoding="utf-8")
    fingerprint.write_text('{"schema_version":1}', encoding="utf-8")
    session.write_text('{"cookies":[],"origins":[]}', encoding="utf-8")
    monkeypatch.setenv("WEBONE_IDENTITY_API_TOKEN", "identity-token")

    try:
        exit_code = main(
            [
                "add",
                "--service-url",
                f"http://127.0.0.1:{server.server_port}",
                "--identity-id",
                "zhihu-added-001",
                "--site-key",
                "zhihu",
                "--account-id",
                "account-added-001",
                "--credential-json",
                str(credential),
                "--fingerprint-json",
                str(fingerprint),
                "--session-json",
                str(session),
            ]
        )
    finally:
        server.shutdown()
        thread.join(timeout=5)

    assert exit_code == 0
    assert auth_headers == ["Bearer identity-token", "Bearer identity-token"]


def test_add_command_uses_site_plugin_for_manual_login(tmp_path: Path, monkeypatch) -> None:
    received: dict[str, dict] = {}
    plugin_names: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers["content-length"])
            payload = json.loads(self.rfile.read(length))
            received[self.path] = payload
            if self.path == "/v1/reserve_proxy":
                body = json.dumps(
                    {
                        "proxy_id": "proxy-001",
                        "upstream_proxy": {
                            "name": "proxy-a",
                            "type": "trojan",
                            "server": "proxy.example.com",
                            "port": 443,
                        },
                    }
                ).encode()
                self.send_response(200)
            else:
                body = json.dumps({"identity_id": payload["identity_id"], "status": "available"}).encode()
                self.send_response(201)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    def fake_run_manual_login(**kwargs):
        plugin_names.append(kwargs["plugin"].name)
        assert kwargs["login_url"] is None
        return CapturedSession(
            session_json='{"format":"webone.session.zhihu.v1","cookies":[{"name":"z_c0"}],"origins":[]}\n'
        )

    monkeypatch.setattr("indentity.cli._run_manual_login", fake_run_manual_login)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    credential = tmp_path / "credential.json"
    fingerprint = tmp_path / "fingerprint.json"
    credential.write_text('{"username":"demo"}', encoding="utf-8")
    fingerprint.write_text('{"schema_version":1}', encoding="utf-8")
    try:
        exit_code = main(
            [
                "add",
                "--service-url",
                f"http://127.0.0.1:{server.server_port}",
                "--identity-id",
                "zhihu-plugin-001",
                "--site-key",
                "zhihu",
                "--account-id",
                "account-plugin-001",
                "--credential-json",
                str(credential),
                "--fingerprint-json",
                str(fingerprint),
            ]
        )
    finally:
        server.shutdown()
        thread.join(timeout=5)

    assert exit_code == 0
    assert plugin_names == ["zhihu"]
    assert json.loads(received["/v1/add_identity"]["session_json"])["format"] == (
        "webone.session.zhihu.v1"
    )


def test_add_proxies_command_parses_and_submits_subscription(capsys, monkeypatch) -> None:
    received = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers["content-length"])
            received.update(json.loads(self.rfile.read(length)))
            body = json.dumps({"added": len(received["proxies"]), "proxy_ids": ["proxy-a"]}).encode()
            self.send_response(201)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    from indentity.proxy.subscription import ProxyNode

    monkeypatch.setattr(
        "indentity.cli._fetch_subscription_nodes",
        lambda _url: [
            ProxyNode(
                name="proxy-a",
                type="trojan",
                server="proxy.example.com",
                port=443,
                password="secret",
                extra={"sni": "proxy.example.com"},
            )
        ],
    )
    subscription_url = "https://subscription.example/test"
    try:
        exit_code = main(
            [
                "add-proxies",
                "--service-url",
                f"http://127.0.0.1:{server.server_port}",
                subscription_url,
            ]
        )
    finally:
        server.shutdown()
        thread.join(timeout=5)

    assert exit_code == 0
    assert received["proxies"][0]["name"] == "proxy-a"
    assert received["proxies"][0]["extra"]["sni"] == "proxy.example.com"
    assert json.loads(capsys.readouterr().out)["added"] == 1
