"""Zhihu crawl plugin backed by one cold identity browser per task."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import time
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol
from uuid import uuid4

from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins.base import PluginFetchResult
from fetcher.extract import extract_links
from fetcher.identity import IdentityBundle, IdentityClient
from fetcher.models import CrawlRequest, CrawlResult, FetchMode, RawDocumentMetadata


class ZhihuIdentityRunner(Protocol):
    async def fetch(
        self,
        *,
        context: CrawlContext,
        request: CrawlRequest,
        bundle: IdentityBundle,
    ) -> CrawlResult:
        """Fetch one Zhihu URL with a freshly acquired identity."""


# 知乎爬取插件
@dataclass(frozen=True)
class ZhihuIdentityPlugin:
    """Zhihu plugin: acquire one identity, cold-start a browser, fetch once, release."""

    name: str = "zhihu_identity"
    identity_service_url: str = field(
        default_factory=lambda: os.getenv("WEBONE_IDENTITY_SERVICE_URL", "http://127.0.0.1:18080")
    )
    identity_client: IdentityClient | None = None
    runner: ZhihuIdentityRunner | None = None

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        client = self.identity_client or IdentityClient(self.identity_service_url)
        owner_instance_id = _owner_instance_id()
        # 同步HTTP调用，获取identitiy
        bundle = await asyncio.to_thread(
            client.acquire,
            site_key="zhihu",
            instance_id=owner_instance_id,
        )
        try:
            # 创建FirefoxIdentityRunner
            runner = self.runner or ColdFirefoxIdentityRunner()
            result = await runner.fetch(context=context, request=request, bundle=bundle)
            return PluginFetchResult(plugin_name=self.name, crawl_result=result)
        finally:
            # 释放identity
            await asyncio.to_thread(
                client.release,
                identity_id=bundle.identity_id,
                instance_id=owner_instance_id,
            )


@dataclass(frozen=True)
class ColdFirefoxIdentityRunner:
    """Cold-start Firefox with the acquired proxy, fingerprint profile, and cookies."""

    headless: bool = field(default_factory=lambda: _env_bool("WEBONE_ZHIHU_HEADLESS", False))
    firefox: Path = field(default_factory=lambda: Path(os.getenv("WEBONE_ZHIHU_FIREFOX", _default_firefox())))
    mihomo: Path = field(default_factory=lambda: Path(os.getenv("WEBONE_ZHIHU_MIHOMO", "/opt/homebrew/bin/mihomo")))
    work_root: Path = field(
        default_factory=lambda: Path(os.getenv("WEBONE_ZHIHU_WORK_DIR", "/private/tmp/webone-fetcher-zhihu"))
    )
    profile_builder: Path = field(
        default_factory=lambda: Path(
            os.getenv("WEBONE_FIREFOX_PROFILE_MATERIALIZER", "firefox_runtime/finger/tools/materialize_profile.py")
        )
    )
    bidi_fetcher: Path = field(
        default_factory=lambda: Path(
            os.getenv("WEBONE_FIREFOX_BIDI_FETCHER", "fetcher/tools/fetch_firefox_bidi.mjs")
        )
    )

    async def fetch(
        self,
        *,
        context: CrawlContext,
        request: CrawlRequest,
        bundle: IdentityBundle,
    ) -> CrawlResult:
        del context
        # 同步抓取
        return await asyncio.to_thread(self._fetch_sync, request, bundle)

    def _fetch_sync(self, request: CrawlRequest, bundle: IdentityBundle) -> CrawlResult:
        if not self.firefox.is_file():
            raise FileNotFoundError(f"Firefox executable not found: {self.firefox}")
        if not self.mihomo.is_file():
            raise FileNotFoundError(f"mihomo executable not found: {self.mihomo}")
        started_at = time.perf_counter()
        self.work_root.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=f"{bundle.identity_id}-", dir=self.work_root) as temp:
            work_dir = Path(temp)
            profile_dir = work_dir / "firefox-profile"
            fingerprint_path = work_dir / "fingerprint.json"
            session_path = work_dir / "session.json"
            output_path = work_dir / "page.json"
            fingerprint_path.write_text(bundle.fingerprint_profile_json, encoding="utf-8")
            session_path.write_text(bundle.session_json, encoding="utf-8")
            fingerprint = json.loads(bundle.fingerprint_profile_json)
            window = _window_profile(fingerprint)
            subprocess.run(
                [
                    "python3",
                    str(self.profile_builder),
                    str(fingerprint_path),
                    "--profile-dir",
                    str(profile_dir),
                ],
                check=True,
                cwd=Path.cwd(),
            )
            local_port = _free_port()
            bidi_port = _free_port()
            mihomo_config = work_dir / "mihomo.yaml"
            mihomo_config.write_text(
                _render_mihomo_config(local_port=local_port, upstream=bundle.upstream_proxy),
                encoding="utf-8",
            )
            _append_firefox_proxy_prefs(profile_dir / "user.js", local_port)
            if self.headless:
                _append_firefox_headless_prefs(profile_dir / "user.js", window)
            # 启动mihomo，准备代理
            process = subprocess.Popen(
                [str(self.mihomo), "-f", str(mihomo_config), "-d", str(work_dir)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            firefox_process = None
            try:
                _wait_for_port("127.0.0.1", local_port, process)
                firefox_stdout_path = work_dir / "firefox.stdout.log"
                firefox_stderr_path = work_dir / "firefox.stderr.log"
                firefox_stdout = firefox_stdout_path.open("wb")
                firefox_stderr = firefox_stderr_path.open("wb")
                firefox_process = subprocess.Popen(
                    _firefox_command(
                        firefox=self.firefox,
                        profile_dir=profile_dir,
                        bidi_port=bidi_port,
                        headless=self.headless,
                        window=window,
                    ),
                    stdout=firefox_stdout,
                    stderr=firefox_stderr,
                )
                try:
                    _wait_for_port("127.0.0.1", bidi_port, firefox_process)
                except Exception as exc:
                    firefox_stdout.flush()
                    firefox_stderr.flush()
                    stderr = firefox_stderr_path.read_text(encoding="utf-8", errors="replace")
                    raise RuntimeError(f"{exc}; Firefox stderr: {stderr[-4000:]}") from exc
                # Node BiDi Helper
                # 传入5个参数
                # - BiDi WebSocket endpoint
                # - 目标 URL
                # - session JSON 文件
                # - 输出 JSON 文件
                # - timeout 毫秒

                # Bidi Helper会完成如下工作
                # 1. 连接 Firefox BiDi
                # 2. session.new
                # 3. 找顶层 browsing context
                # 4. 注入 cookies
                # 5. navigate 到目标 URL
                # 6. script.evaluate 读取页面 HTML
                # 7. 写到 page.json
                subprocess.run(
                    [
                        "node",
                        str(self.bidi_fetcher),
                        f"ws://127.0.0.1:{bidi_port}/session",
                        str(request.url),
                        str(session_path),
                        str(output_path),
                        str(int(request.timeout_seconds * 1000)),
                        str(window["inner_width"]),
                        str(window["inner_height"]),
                        str(window["backing_scale"]),
                        "1" if self.headless else "0",
                    ],
                    check=True,
                    cwd=Path.cwd(),
                )
                page = json.loads(output_path.read_text(encoding="utf-8"))
                if self.headless:
                    _require_headless_environment(page, fingerprint, window)
                _require_ready_page(page)
                body = str(page.get("html") or "").encode("utf-8")
                final_url = str(page.get("url") or request.url)
                elapsed_ms = round((time.perf_counter() - started_at) * 1000)
                return CrawlResult(
                    request=request,
                    metadata=RawDocumentMetadata(
                        url=str(request.url),
                        final_url=final_url,
                        fetch_mode=FetchMode.RENDER,
                        status_code=200,
                        content_type=str(page.get("contentType") or "text/html"),
                        elapsed_ms=elapsed_ms,
                        body_sha256=sha256(body).hexdigest(),
                        body_bytes=len(body),
                        links=extract_links(body.decode("utf-8", errors="replace"), final_url),
                    ),
                    body=body,
                    success=True,
                )
            finally:
                if firefox_process is not None:
                    firefox_process.terminate()
                    try:
                        firefox_process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        firefox_process.kill()
                        firefox_process.wait()
                if "firefox_stdout" in locals():
                    firefox_stdout.close()
                if "firefox_stderr" in locals():
                    firefox_stderr.close()
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def _owner_instance_id() -> str:
    return f"fetcher-zhihu-{socket.gethostname()}-{os.getpid()}-{uuid4().hex}"


def _default_firefox() -> str:
    return os.getenv("WEBONE_FIREFOX_PATH", "/Applications/Firefox.app/Contents/MacOS/firefox")


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean")


def _window_profile(fingerprint: dict[str, Any]) -> dict[str, int]:
    window = fingerprint.get("window")
    if not isinstance(window, dict):
        window = {}
    return {
        "inner_width": int(window.get("inner_width", 1280)),
        "inner_height": int(window.get("inner_height", 648)),
        "outer_width": int(window.get("outer_width", 1280)),
        "outer_height": int(window.get("outer_height", 732)),
        "backing_scale": int(window.get("backing_scale", 2)),
    }


def _firefox_command(
    *,
    firefox: Path,
    profile_dir: Path,
    bidi_port: int,
    headless: bool,
    window: dict[str, int],
) -> list[str]:
    command = [str(firefox)]
    if headless:
        command.extend(
            [
                "--headless",
                "--width",
                str(window["outer_width"]),
                "--height",
                str(window["outer_height"]),
            ]
        )
    command.extend(
        [
            "--profile",
            str(profile_dir),
            "--no-remote",
            "--remote-debugging-port",
            str(bidi_port),
            "--remote-allow-hosts",
            "127.0.0.1,localhost",
            "--remote-allow-origins",
            f"http://127.0.0.1:{bidi_port},http://localhost:{bidi_port}",
        ]
    )
    if not headless:
        command.append("about:blank")
    return command


def _render_mihomo_config(*, local_port: int, upstream: dict[str, Any]) -> str:
    name = str(upstream["name"])
    lines = [
        f"mixed-port: {local_port}",
        "allow-lan: false",
        "mode: rule",
        "log-level: info",
        "",
        "proxies:",
        f"  - name: {_quote_yaml(name)}",
        f"    type: {upstream['type']}",
        f"    server: {_quote_yaml(str(upstream['server']))}",
        f"    port: {upstream['port']}",
    ]
    for key in ("username", "password", "cipher", "uuid"):
        value = upstream.get(key)
        if value:
            lines.append(f"    {key}: {_quote_yaml(str(value))}")
    for key, value in sorted((upstream.get("extra") or {}).items()):
        lines.append(f"    {key}: {_yaml_value(value)}")
    if upstream.get("type") in {"socks5", "ss"}:
        lines.append("    udp: true")
    lines.extend(["", "rules:", f"  - {_quote_yaml(f'MATCH,{name}')}", ""])
    return "\n".join(lines)


def _quote_yaml(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _yaml_value(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return str(value)
    if value is None:
        return "null"
    return _quote_yaml(str(value))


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


def _append_firefox_headless_prefs(user_js: Path, window: dict[str, int]) -> None:
    with user_js.open("a", encoding="utf-8") as handle:
        handle.write(
            "\n".join(
                [
                    'user_pref("webone.fingerprint.window.override_enabled", true);',
                    f'user_pref("layout.css.devPixelsPerPx", "{window["backing_scale"]}");',
                    "",
                ]
            )
        )


def _require_ready_page(page: dict[str, Any]) -> None:
    readiness = page.get("readiness")
    if isinstance(readiness, dict) and readiness.get("stable") is True:
        return
    state = readiness.get("state") if isinstance(readiness, dict) else None
    raise RuntimeError(f"Zhihu page did not finish rendering: {state!r}")


def _require_headless_environment(
    page: dict[str, Any],
    fingerprint: dict[str, Any],
    window: dict[str, int],
) -> None:
    environment = page.get("browserEnvironment")
    if not isinstance(environment, dict):
        raise RuntimeError("headless browser environment was not captured")
    actual_window = environment.get("window")
    actual_screen = environment.get("screen")
    actual_navigator = environment.get("navigator")
    expected_screen = fingerprint.get("screen")
    expected_identity = fingerprint.get("identity")
    if not all(
        isinstance(value, dict)
        for value in (actual_window, actual_screen, actual_navigator, expected_screen, expected_identity)
    ):
        raise RuntimeError("headless browser environment is incomplete")
    expected = {
        "innerWidth": window["inner_width"],
        "innerHeight": window["inner_height"],
        "outerWidth": window["outer_width"],
        "outerHeight": window["outer_height"],
        "screenX": int(fingerprint.get("window", {}).get("screen_x", 4)),
        "screenY": int(fingerprint.get("window", {}).get("screen_y", 30)),
        "devicePixelRatio": expected_screen["device_pixel_ratio"],
    }
    mismatches = {
        key: {"expected": value, "actual": actual_window.get(key)}
        for key, value in expected.items()
        if actual_window.get(key) != value
    }
    for key, profile_key in (
        ("width", "width"),
        ("height", "height"),
        ("availWidth", "avail_width"),
        ("availHeight", "avail_height"),
    ):
        expected_value = expected_screen[profile_key]
        if actual_screen.get(key) != expected_value:
            mismatches[f"screen.{key}"] = {
                "expected": expected_value,
                "actual": actual_screen.get(key),
            }
    if actual_navigator.get("webdriver") is not False:
        mismatches["navigator.webdriver"] = {
            "expected": False,
            "actual": actual_navigator.get("webdriver"),
        }
    if actual_navigator.get("userAgent") != expected_identity["user_agent"]:
        mismatches["navigator.userAgent"] = {
            "expected": expected_identity["user_agent"],
            "actual": actual_navigator.get("userAgent"),
        }
    if mismatches:
        raise RuntimeError(f"headless browser environment mismatch: {mismatches!r}")
