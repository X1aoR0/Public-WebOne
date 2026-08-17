"""Parse the Clash/mihomo subscription used by the identity CLI."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import yaml


@dataclass(frozen=True)
class ProxyNode:
    """A normalized upstream proxy node suitable for mihomo rendering."""

    name: str
    type: str
    server: str
    port: int
    username: str | None = None
    password: str | None = None
    cipher: str | None = None
    uuid: str | None = None
    extra: dict[str, Any] | None = None


def parse_subscription(payload: str) -> list[ProxyNode]:
    """Return usable proxy nodes from a Clash/mihomo YAML document."""

    document = yaml.safe_load(payload)
    if not isinstance(document, dict):
        raise ValueError("subscription must be a Clash/mihomo YAML mapping")
    raw_nodes = document.get("proxies")
    if not isinstance(raw_nodes, list):
        raise ValueError("subscription does not contain a proxies list")
    nodes = [_node_from_mapping(item) for item in raw_nodes if isinstance(item, dict)]
    return [node for node in nodes if _is_usable_node(node)]


def _is_usable_node(node: ProxyNode) -> bool:
    if not node.server or node.port <= 0:
        return False
    if node.server in {"127.0.0.1", "localhost"} and node.port == 1:
        return False
    if node.password == "cfw-unsupported":
        return False
    return True


def _node_from_mapping(item: dict[str, Any]) -> ProxyNode:
    known = {
        "name",
        "type",
        "server",
        "port",
        "username",
        "password",
        "cipher",
        "uuid",
    }
    extra = {str(key): value for key, value in item.items() if key not in known}
    return ProxyNode(
        name=str(item.get("name") or f"{item.get('type')}-{item.get('server')}-{item.get('port')}"),
        type=str(item.get("type") or "socks5"),
        server=str(item.get("server") or ""),
        port=int(item.get("port") or 0),
        username=item.get("username"),
        password=item.get("password"),
        cipher=item.get("cipher"),
        uuid=item.get("uuid"),
        extra=extra,
    )
