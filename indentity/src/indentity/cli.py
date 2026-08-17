"""WebOne Identity Service 命令行入口。"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import requests

from indentity import __version__
from indentity.api.server import serve
from indentity.cli_plugins import CapturedSession, LoginContext, get_cli_plugin
from indentity.cli_plugins.base import IdentityCliPlugin
from indentity.models import (
    AddIdentityRequest,
    AddProxiesRequest,
    ProxyReservation,
    UpstreamProxyPayload,
)
from indentity.proxy.mihomo import MihomoInstanceSpec, write_mihomo_config
from indentity.proxy.health import check_proxy_with_mihomo
from indentity.proxy.subscription import parse_subscription
from indentity.service import IdentityService
from indentity.storage import MySQLIdentityRepository, initialize_schema
from indentity.storage.mysql import connect_mysql


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="webone-indentity",
        description="Manage authenticated identities for WebOne fetchers.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    subparsers = parser.add_subparsers(dest="command")

    add_proxies = subparsers.add_parser(
        "add-proxies",
        help="Parse a proxy subscription on this laptop and add all usable nodes to a remote identity service.",
    )
    add_proxies.add_argument("--service-url", required=True)
    add_proxies.add_argument("subscription_url")

    add_cmd = subparsers.add_parser(
        "add",
        help="Add a manually prepared identity from this laptop to a remote identity service.",
    )
    add_cmd.add_argument("--service-url", required=True)
    add_cmd.add_argument("--identity-id", required=True)
    add_cmd.add_argument("--site-key", required=True)
    add_cmd.add_argument("--account-id", required=True)
    add_cmd.add_argument("--credential-json", type=Path, required=True)
    add_cmd.add_argument("--fingerprint-json", type=Path, required=True)
    add_cmd.add_argument("--plugin")
    add_cmd.add_argument("--session-json", type=Path)
    add_cmd.add_argument("--work-dir", type=Path)
    add_cmd.add_argument("--login-url")
    add_cmd.add_argument("--firefox", type=Path, default=_default_firefox())
    add_cmd.add_argument("--mihomo", type=Path, default=_default_mihomo())

    serve_cmd = subparsers.add_parser("serve", help="Run the minimal identity HTTP API.")
    serve_cmd.add_argument("--host", default="127.0.0.1")
    serve_cmd.add_argument("--port", type=int, default=18080)
    serve_cmd.add_argument("--proxy-health-interval-seconds", type=int, default=300)
    serve_cmd.add_argument("--proxy-health-probe-url", default="https://api.ipify.org")
    serve_cmd.add_argument("--disable-proxy-health", action="store_true")
    serve_cmd.add_argument("--health-work-dir", type=Path, default=Path(tempfile.gettempdir()) / "webone-indentity-health")
    serve_cmd.add_argument("--mihomo", type=Path, default=_default_mihomo())
    serve_cmd.add_argument("--api-token", default=os.getenv("WEBONE_IDENTITY_API_TOKEN", ""))
    add_mysql_args(serve_cmd)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "add-proxies":
        nodes = _fetch_subscription_nodes(args.subscription_url)
        request = AddProxiesRequest(
            proxies=tuple(
                UpstreamProxyPayload(
                    name=node.name,
                    type=node.type,
                    server=node.server,
                    port=node.port,
                    username=node.username,
                    password=node.password,
                    cipher=node.cipher,
                    uuid=node.uuid,
                    extra=node.extra or {},
                )
                for node in nodes
            ),
        )
        response = requests.post(
            f"{args.service_url.rstrip('/')}/v1/add_proxies",
            json=request.model_dump(mode="json"),
            headers=_auth_headers(),
            timeout=60,
        )
        response.raise_for_status()
        print(json.dumps(response.json(), ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "add":
        service_url = args.service_url.rstrip("/")
        reservation_response = requests.post(
            f"{service_url}/v1/reserve_proxy",
            json={"identity_id": args.identity_id},
            headers=_auth_headers(),
            timeout=30,
        )
        reservation_response.raise_for_status()
        reservation = ProxyReservation(**reservation_response.json())
        work_dir = args.work_dir or Path(tempfile.gettempdir()) / "webone-indentity-add" / args.identity_id
        work_dir.mkdir(parents=True, exist_ok=True)
        try:
            credential_json = args.credential_json.read_text(encoding="utf-8")
            if args.session_json is None:
                plugin = get_cli_plugin(args.plugin or args.site_key)
                session = _run_manual_login(
                    plugin=plugin,
                    identity_id=args.identity_id,
                    site_key=args.site_key,
                    account_id=args.account_id,
                    credential_json=credential_json,
                    upstream=reservation.upstream_proxy,
                    fingerprint_path=args.fingerprint_json,
                    work_dir=work_dir,
                    login_url=args.login_url,
                    firefox=args.firefox,
                    mihomo=args.mihomo,
                )
                session_json = session.session_json
            else:
                session_json = args.session_json.read_text(encoding="utf-8")
            request = AddIdentityRequest(
                identity_id=args.identity_id,
                site_key=args.site_key,
                account_id=args.account_id,
                credential_json=credential_json,
                proxy_id=reservation.proxy_id,
                fingerprint_profile_json=args.fingerprint_json.read_text(encoding="utf-8"),
                session_json=session_json,
            )
            response = requests.post(
                f"{service_url}/v1/add_identity",
                json=request.model_dump(mode="json"),
                headers=_auth_headers(),
                timeout=30,
            )
            response.raise_for_status()
            print(json.dumps(response.json(), ensure_ascii=False, sort_keys=True))
            return 0
        except BaseException:
            try:
                _release_proxy_reservation(
                    service_url,
                    proxy_id=reservation.proxy_id,
                    identity_id=args.identity_id,
                )
            except Exception as release_error:
                print(
                    f"warning: failed to release proxy reservation: {release_error}",
                    file=sys.stderr,
                )
            raise
    if args.command == "serve":
        connection = _connect_from_args(args)
        initialize_schema(connection)
        service = IdentityService(repository=MySQLIdentityRepository(connection))
        if not args.disable_proxy_health:
            _start_proxy_health_worker(service, args)
        serve(service, args.host, args.port, api_token=args.api_token)
        return 0

    parser.print_help()
    return 0


def add_mysql_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--mysql-host", default=os.getenv("WEBONE_MYSQL_HOST", "127.0.0.1"))
    parser.add_argument("--mysql-port", type=int, default=int(os.getenv("WEBONE_MYSQL_PORT", "3306")))
    parser.add_argument("--mysql-user", default=os.getenv("WEBONE_MYSQL_USER", "webone"))
    parser.add_argument("--mysql-password", default=os.getenv("WEBONE_MYSQL_PASSWORD", ""))
    parser.add_argument(
        "--mysql-database",
        default=os.getenv("WEBONE_IDENTITY_MYSQL_DATABASE", "webone_indentity"),
    )


def _connect_from_args(args: argparse.Namespace):
    return connect_mysql(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_password,
        database=args.mysql_database,
    )


def _fetch_subscription_nodes(url: str):
    if not url.startswith(("http://", "https://")):
        raise ValueError("subscription_url must be an HTTP(S) URL")
    response = requests.get(
        url,
        headers={"user-agent": "ClashforWindows/0.20.39"},
        timeout=20,
    )
    response.raise_for_status()
    nodes = parse_subscription(response.text)
    if not nodes:
        raise RuntimeError("subscription did not contain any usable proxy nodes")
    return nodes


def _release_proxy_reservation(
    service_url: str,
    *,
    proxy_id: str,
    identity_id: str,
) -> None:
    response = requests.post(
        f"{service_url}/v1/release_proxy",
        json={
            "proxy_id": proxy_id,
            "identity_id": identity_id,
        },
        headers=_auth_headers(),
        timeout=30,
    )
    response.raise_for_status()


def _default_firefox() -> Path:
    return Path(os.getenv("WEBONE_FIREFOX_PATH", "/Applications/Firefox.app/Contents/MacOS/firefox"))


def _default_mihomo() -> Path:
    configured = os.getenv("WEBONE_MIHOMO_PATH")
    if configured:
        return Path(configured)
    resolved = shutil.which("mihomo")
    return Path(resolved) if resolved else Path("mihomo")


def _auth_headers() -> dict[str, str]:
    token = os.getenv("WEBONE_IDENTITY_API_TOKEN", "")
    if not token:
        return {}
    return {"authorization": f"Bearer {token}"}


def _start_proxy_health_worker(service: IdentityService, args: argparse.Namespace) -> None:
    interval = max(1, int(args.proxy_health_interval_seconds))

    def worker() -> None:
        while True:
            time.sleep(interval)
            result = service.check_proxy_health_once(
                lambda target: check_proxy_with_mihomo(
                    target,
                    work_root=args.health_work_dir,
                    mihomo=args.mihomo,
                    probe_url=args.proxy_health_probe_url,
                )
            )
            print(json.dumps({"proxy_health": result.model_dump()}, sort_keys=True), file=sys.stderr)

    thread = threading.Thread(target=worker, name="proxy-health", daemon=True)
    thread.start()


def _run_manual_login(
    *,
    plugin: IdentityCliPlugin,
    identity_id: str,
    site_key: str,
    account_id: str,
    credential_json: str,
    upstream: UpstreamProxyPayload,
    fingerprint_path: Path,
    work_dir: Path,
    login_url: str | None,
    firefox: Path,
    mihomo: Path,
) -> CapturedSession:
    if not firefox.is_file():
        raise FileNotFoundError(f"Firefox executable not found: {firefox}")
    if not mihomo.is_file():
        raise FileNotFoundError(f"mihomo executable not found: {mihomo}")

    socks_port = _free_port()
    bidi_port = _free_port()
    mihomo_dir = work_dir / "mihomo"
    firefox_profile_dir = work_dir / "firefox-profile"
    spec = MihomoInstanceSpec(
        local_port=socks_port,
        config_path=mihomo_dir / "mihomo.yaml",
        upstream=_proxy_node_from_payload(upstream),
    )
    write_mihomo_config(spec)
    mihomo_process = subprocess.Popen(
        [str(mihomo), "-f", str(spec.config_path), "-d", str(mihomo_dir)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_port("127.0.0.1", socks_port, mihomo_process)
        bidi_ws_url = f"ws://127.0.0.1:{bidi_port}/session"
        context = LoginContext(
            identity_id=identity_id,
            site_key=site_key,
            account_id=account_id,
            credential_json=credential_json,
            upstream_proxy=upstream,
            fingerprint_json_path=fingerprint_path,
            work_dir=work_dir,
            firefox_profile_dir=firefox_profile_dir,
            bidi_ws_url=bidi_ws_url,
        )
        plugin.before_login(context)
        effective_login_url = login_url or plugin.default_login_url(context)
        subprocess.run(
            [
                "python3",
                "firefox_runtime/finger/tools/materialize_profile.py",
                str(fingerprint_path),
                "--profile-dir",
                str(firefox_profile_dir),
            ],
            check=True,
            cwd=Path.cwd(),
        )
        _append_firefox_proxy_prefs(firefox_profile_dir / "user.js", socks_port)
        firefox_process = subprocess.Popen(
            [
                str(firefox),
                "--profile",
                str(firefox_profile_dir),
                "--no-remote",
                "--remote-debugging-port",
                str(bidi_port),
                "--remote-allow-hosts",
                "127.0.0.1,localhost",
                "--remote-allow-origins",
                f"http://127.0.0.1:{bidi_port},http://localhost:{bidi_port}",
                effective_login_url,
            ]
        )
        try:
            _wait_for_port("127.0.0.1", bidi_port, firefox_process)
            input("请在 Firefox 中完成手动登录，确认成功后按回车采集 Cookie...")
            session = plugin.capture_session(context)
            plugin.validate_session(context, session)
        finally:
            firefox_process.terminate()
            try:
                firefox_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                firefox_process.kill()
                firefox_process.wait()
    finally:
        mihomo_process.terminate()
        try:
            mihomo_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mihomo_process.kill()
            mihomo_process.wait()
    return session


def _proxy_node_from_payload(payload: UpstreamProxyPayload):
    from indentity.proxy.subscription import ProxyNode

    return ProxyNode(
        name=payload.name,
        type=payload.type,
        server=payload.server,
        port=payload.port,
        username=payload.username,
        password=payload.password,
        cipher=payload.cipher,
        uuid=payload.uuid,
        extra=payload.extra,
    )


def _append_firefox_proxy_prefs(user_js: Path, socks_port: int) -> None:
    with user_js.open("a", encoding="utf-8") as handle:
        handle.write(
            "\n".join(
                [
                    'user_pref("network.proxy.type", 1);',
                    'user_pref("network.proxy.socks", "127.0.0.1");',
                    f'user_pref("network.proxy.socks_port", {socks_port});',
                    'user_pref("network.proxy.socks_version", 5);',
                    'user_pref("network.proxy.socks_remote_dns", true);',
                    'user_pref("network.proxy.no_proxies_on", "");',
                    "",
                ]
            )
        )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(host: str, port: int, process: subprocess.Popen, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"process exited before {host}:{port} became ready")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            if sock.connect_ex((host, port)) == 0:
                return
        time.sleep(0.2)
    raise TimeoutError(f"timed out waiting for {host}:{port}")
