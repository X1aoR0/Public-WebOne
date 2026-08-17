"""Mihomo config rendering for identity-local proxy instances."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from indentity.proxy.subscription import ProxyNode


@dataclass(frozen=True)
class MihomoInstanceSpec:
    """A local mihomo instance with one fixed upstream."""

    local_port: int
    config_path: Path
    upstream: ProxyNode


def render_mihomo_config(spec: MihomoInstanceSpec) -> str:
    """Render a minimal mihomo config for one identity and one upstream."""

    node = spec.upstream
    lines = [
        f"mixed-port: {spec.local_port}",
        "allow-lan: false",
        "mode: rule",
        "log-level: info",
        "",
        "proxies:",
    ]
    lines.extend(_render_proxy(node))
    lines.extend(
        [
            "",
            "rules:",
            f"  - {quote_yaml(f'MATCH,{node.name}')}",
            "",
        ]
    )
    return "\n".join(lines)


def write_mihomo_config(spec: MihomoInstanceSpec) -> Path:
    """Write the rendered config to disk."""

    spec.config_path.parent.mkdir(parents=True, exist_ok=True)
    spec.config_path.write_text(render_mihomo_config(spec), encoding="utf-8")
    return spec.config_path


def quote_yaml(value: str) -> str:
    """Quote a scalar conservatively for the small YAML subset we emit."""

    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _render_proxy(node: ProxyNode) -> list[str]:
    lines = [
        f"  - name: {quote_yaml(node.name)}",
        f"    type: {node.type}",
        f"    server: {quote_yaml(node.server)}",
        f"    port: {node.port}",
    ]
    if node.username:
        lines.append(f"    username: {quote_yaml(node.username)}")
    if node.password:
        lines.append(f"    password: {quote_yaml(node.password)}")
    if node.cipher:
        lines.append(f"    cipher: {quote_yaml(node.cipher)}")
    if node.uuid:
        lines.append(f"    uuid: {quote_yaml(node.uuid)}")
    for key, value in sorted((node.extra or {}).items()):
        lines.append(f"    {key}: {_yaml_value(value)}")
    if node.type in {"socks5", "ss"}:
        lines.append("    udp: true")
    return lines


def _yaml_value(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return str(value)
    if value is None:
        return "null"
    return quote_yaml(str(value))
