#!/usr/bin/env python3
"""打开一个注入了已存 identity session 的 Firefox 窗口，人工验证站点登录态是否仍然有效。

用途:拿一份 identity bundle(含 fingerprint_profile_json / session_json / upstream_proxy),
按其指纹生成一个干净的 Firefox profile,通过 mihomo 起 bundle 里的上游代理,
把 session 的 cookie 注入 cookies.sqlite,然后用该 profile + SOCKS 代理打开目标站点。

这不是入库流程,只做"这套 identity 现在还能不能用"的人工肉眼验证。验证 OK 后再用
`webone-indentity add --session-json ...` 写入云上 identity 库。

前提(本地可视化环境):
  - Firefox 可执行文件(默认取 indentity CLI 里的 Nightly 路径,可用 --firefox 覆盖)
  - mihomo(默认从 PATH 查找,可用 --mihomo 覆盖)
  - node(用于通过 BiDi 注入 cookie)

示例:
  .venv/bin/python indentity/tools/verify_identity_session.py \
    --bundle /path/to/identity.bundle.json \
    --open-url https://www.zhihu.com/
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "indentity" / "src"))

from indentity.proxy.mihomo import MihomoInstanceSpec, write_mihomo_config  # noqa: E402
from indentity.proxy.subscription import ProxyNode  # noqa: E402

DEFAULT_FIREFOX = Path(os.getenv("WEBONE_FIREFOX_PATH", "/Applications/Firefox.app/Contents/MacOS/firefox"))
PROFILE_BUILDER = REPO_ROOT / "firefox_runtime" / "finger" / "tools" / "materialize_profile.py"
INJECT_MJS = REPO_ROOT / "indentity" / "tools" / "inject_cookies_bidi.mjs"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True, help="identity bundle JSON。")
    parser.add_argument("--open-url", default="https://www.zhihu.com/", help="打开的验证 URL。")
    parser.add_argument(
        "--work-dir",
        type=Path,
        help="工作目录;默认系统临时目录下的 webone-identity-verify/<identity_id>。",
    )
    parser.add_argument("--firefox", type=Path, default=DEFAULT_FIREFOX)
    parser.add_argument("--mihomo", type=Path, default=default_mihomo())
    return parser.parse_args()


def default_mihomo() -> Path:
    configured = os.getenv("WEBONE_MIHOMO_PATH")
    if configured:
        return Path(configured)
    resolved = shutil.which("mihomo")
    return Path(resolved) if resolved else Path("mihomo")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_port(host: str, port: int, process: subprocess.Popen, timeout: float = 20.0) -> None:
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


def proxy_node_from_payload(payload: dict) -> ProxyNode:
    return ProxyNode(
        name=payload["name"],
        type=payload["type"],
        server=payload["server"],
        port=int(payload["port"]),
        username=payload.get("username"),
        password=payload.get("password"),
        cipher=payload.get("cipher"),
        uuid=payload.get("uuid"),
        extra=payload.get("extra") or {},
    )


def append_socks_prefs(user_js: Path, socks_port: int) -> None:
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


def main() -> int:
    args = parse_args()
    if not args.firefox.is_file():
        print(f"Firefox 不存在: {args.firefox}", file=sys.stderr)
        return 1
    if not args.mihomo.is_file():
        print(f"mihomo 不存在: {args.mihomo}", file=sys.stderr)
        return 1

    bundle = json.loads(args.bundle.read_text(encoding="utf-8"))
    identity_id = bundle.get("identity_id", "unknown")
    fingerprint = bundle["fingerprint_profile_json"]
    session_json = bundle["session_json"]
    if not isinstance(session_json, str):
        session_json = json.dumps(session_json, ensure_ascii=False)
    session = json.loads(session_json)
    cookies = session.get("cookies", [])
    upstream = bundle["upstream_proxy"]

    work_dir = args.work_dir or Path(tempfile.gettempdir()) / "webone-identity-verify" / identity_id
    work_dir.mkdir(parents=True, exist_ok=True)
    fingerprint_path = work_dir / "fingerprint.json"
    fingerprint_path.write_text(fingerprint, encoding="utf-8")
    session_path = work_dir / "session.json"
    session_path.write_text(session_json, encoding="utf-8")
    profile_dir = work_dir / "firefox-profile"
    profile_dir.mkdir(parents=True, exist_ok=True)
    mihomo_dir = work_dir / "mihomo"

    print(f"[verify] identity={identity_id} cookies={len(cookies)} proxy={upstream.get('name')}")

    # 1) 按指纹生成 profile 的 user.js(复用现成工具)。
    subprocess.run(
        ["python3", str(PROFILE_BUILDER), str(fingerprint_path), "--profile-dir", str(profile_dir)],
        check=True,
        cwd=str(REPO_ROOT),
    )

    # 2) 起 mihomo 上游代理(复用 indentity.proxy.mihomo)。
    socks_port = free_port()
    spec = MihomoInstanceSpec(
        local_port=socks_port,
        config_path=mihomo_dir / "mihomo.yaml",
        upstream=proxy_node_from_payload(upstream),
    )
    write_mihomo_config(spec)
    mihomo_process = subprocess.Popen(
        [str(args.mihomo), "-f", str(spec.config_path), "-d", str(mihomo_dir)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    firefox_process: subprocess.Popen | None = None
    try:
        wait_for_port("127.0.0.1", socks_port, mihomo_process)
        append_socks_prefs(profile_dir / "user.js", socks_port)

        # 3) 用 --remote-debugging-port 启动可视 Firefox(和 identity add 登录流程同一套启动方式)。
        bidi_port = free_port()
        bidi_ws_url = f"ws://127.0.0.1:{bidi_port}/session"
        print(f"[verify] launching Firefox (BiDi :{bidi_port}) ...")
        firefox_process = subprocess.Popen(
            [
                str(args.firefox),
                "--profile",
                str(profile_dir),
                "--no-remote",
                "--remote-debugging-port",
                str(bidi_port),
                "--remote-allow-hosts",
                "127.0.0.1,localhost",
                "--remote-allow-origins",
                f"http://127.0.0.1:{bidi_port},http://localhost:{bidi_port}",
                "about:blank",
            ]
        )
        wait_for_port("127.0.0.1", bidi_port, firefox_process)

        # 4) 通过 BiDi 注入 cookie(复用 fetcher 的 storage.setCookie 逻辑)并导航到验证 URL,
        #    然后 mjs 常驻保持会话,窗口停在目标页面供人工确认。关闭 Firefox 后 mjs 自行退出。
        print(f"[verify] injecting cookies over BiDi and opening {args.open_url}")
        print("[verify] 看完请直接关闭 Firefox 窗口;关闭后脚本会自动清理 mihomo。")
        inject = subprocess.run(
            [
                "node",
                str(INJECT_MJS),
                bidi_ws_url,
                args.open_url,
                str(session_path),
            ]
        )
        if inject.returncode != 0:
            print(f"[verify] cookie injection exited with {inject.returncode}", file=sys.stderr)
    finally:
        if firefox_process is not None and firefox_process.poll() is None:
            firefox_process.terminate()
            try:
                firefox_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                firefox_process.kill()
                firefox_process.wait()
        mihomo_process.terminate()
        try:
            mihomo_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mihomo_process.kill()
            mihomo_process.wait()
    print("[verify] done")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
