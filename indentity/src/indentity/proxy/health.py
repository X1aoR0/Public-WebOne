"""Proxy health checking helpers."""

from __future__ import annotations

import socket
import subprocess
import time
from pathlib import Path

import requests

from indentity.models import ProxyHealthTarget, UpstreamProxyPayload
from indentity.proxy.mihomo import MihomoInstanceSpec, write_mihomo_config
from indentity.proxy.subscription import ProxyNode


def check_proxy_with_mihomo(
    target: ProxyHealthTarget,
    *,
    work_root: Path,
    mihomo: Path,
    probe_url: str = "https://api.ipify.org",
    timeout: float = 15.0,
) -> bool:
    upstream = UpstreamProxyPayload.model_validate_json(target.proxy_json)
    local_port = _free_port()
    work_dir = work_root / target.identity_id
    spec = MihomoInstanceSpec(
        local_port=local_port,
        config_path=work_dir / "mihomo.yaml",
        upstream=_proxy_node_from_payload(upstream),
    )
    write_mihomo_config(spec)
    process = subprocess.Popen(
        [str(mihomo), "-f", str(spec.config_path), "-d", str(work_dir)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        _wait_for_port("127.0.0.1", local_port, process, timeout=timeout)
        response = requests.get(
            probe_url,
            proxies={
                "http": f"http://127.0.0.1:{local_port}",
                "https": f"http://127.0.0.1:{local_port}",
            },
            timeout=timeout,
        )
        return response.status_code < 500
    except Exception:
        return False
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def _proxy_node_from_payload(payload: UpstreamProxyPayload) -> ProxyNode:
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


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_port(host: str, port: int, process: subprocess.Popen, timeout: float) -> None:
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
