from __future__ import annotations

from pathlib import Path

from indentity.proxy.mihomo import MihomoInstanceSpec, render_mihomo_config
from indentity.proxy.subscription import ProxyNode, parse_subscription


def test_parse_clash_subscription_filters_unusable_nodes() -> None:
    nodes = parse_subscription(
        """
proxies:
  - name: unsupported
    type: ss
    server: 127.0.0.1
    port: 1
    password: cfw-unsupported
  - name: proxy-a
    type: trojan
    server: proxy-a.example.com
    port: 443
    password: secret
    sni: proxy-a.example.com
"""
    )

    assert [node.name for node in nodes] == ["proxy-a"]
    assert nodes[0].type == "trojan"
    assert nodes[0].server == "proxy-a.example.com"
    assert nodes[0].extra == {"sni": "proxy-a.example.com"}


def test_render_mihomo_config() -> None:
    spec = MihomoInstanceSpec(
        local_port=18001,
        config_path=Path("/tmp/zhihu-001/mihomo.yaml"),
        upstream=ProxyNode(
            name="proxy-a",
            type="socks5",
            server="proxy-a.example.com",
            port=1080,
            username="user",
            password="pass",
        ),
    )

    config = render_mihomo_config(spec)

    assert "mixed-port: 18001" in config
    assert 'name: "proxy-a"' in config
    assert '  - "MATCH,proxy-a"' in config
    assert "proxy-groups:" not in config
