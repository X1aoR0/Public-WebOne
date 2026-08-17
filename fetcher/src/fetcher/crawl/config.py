"""Load crawl plugin routing configuration."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fetcher.crawl.plugins import (
    AhuHomeRenderPlugin,
    CrawlPlugin,
    DefaultHttpPlugin,
    GenericPlaywrightRenderPlugin,
    ZhihuIdentityPlugin,
)
from fetcher.crawl.router import CrawlPluginRouter, PluginRouteRule

# 从Json中读取当前的路由配置
def load_crawl_plugin_router(path: str | Path | None) -> CrawlPluginRouter:
    """从 JSON 配置加载插件路由；未配置时返回默认路由。"""
    if path is None:
        return CrawlPluginRouter(
            plugins=_build_plugins({"generic_playwright_render"}),
            default_plugin_name="generic_playwright_render",
        )

    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("crawl plugin config must be a JSON object")

    default_plugin = _optional_str(payload, "default_plugin", "generic_playwright_render")
    rules_payload = payload.get("rules", [])
    if not isinstance(rules_payload, list):
        raise ValueError("crawl plugin config field 'rules' must be a list")

    rules = tuple(_route_rule_from_json(item) for item in rules_payload)
    plugin_names = {default_plugin, *(rule.plugin_name for rule in rules)}
    return CrawlPluginRouter(
        plugins=_build_plugins(plugin_names),
        rules=rules,
        default_plugin_name=default_plugin,
    )


def _build_plugins(plugin_names: set[str]) -> dict[str, CrawlPlugin]:
    """按配置实际引用的名称创建内置 crawl plugin。

    配置文件仍然只负责路由：domain/path -> plugin name。具体渲染编排逻辑
    写在各个插件类里，不在 JSON 里定义步骤。没有被规则引用的插件不会
    被实例化；默认路由现在走通用 Playwright，显式配置 default_http 时才回退轻量 HTTP。
    """

    factories = {
        "ahu_home_render": AhuHomeRenderPlugin,
        "default_http": DefaultHttpPlugin,
        "generic_playwright_render": GenericPlaywrightRenderPlugin,
        "zhihu_identity": ZhihuIdentityPlugin,
    }
    unknown = sorted(plugin_names - factories.keys())
    if unknown:
        raise ValueError(f"unknown crawl plugin in route rule: {unknown[0]}")
    return {name: factories[name]() for name in plugin_names}


def _route_rule_from_json(payload: Any) -> PluginRouteRule:
    if not isinstance(payload, dict):
        raise ValueError("crawl plugin route rule must be a JSON object")
    return PluginRouteRule(
        plugin_name=_required_str(payload, "plugin"),
        domains=_str_tuple(payload.get("domains", ())),
        path_prefixes=_str_tuple(payload.get("path_prefixes", ("/",))),
        priority=_optional_int(payload, "priority", 0),
        include_subdomains=_optional_bool(payload, "include_subdomains", True),
    )


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"crawl plugin config field {key!r} must be a non-empty string")
    return value


def _optional_str(payload: dict[str, Any], key: str, default: str) -> str:
    value = payload.get(key, default)
    if not isinstance(value, str) or not value:
        raise ValueError(f"crawl plugin config field {key!r} must be a non-empty string")
    return value


def _optional_int(payload: dict[str, Any], key: str, default: int) -> int:
    value = payload.get(key, default)
    if not isinstance(value, int):
        raise ValueError(f"crawl plugin config field {key!r} must be an integer")
    return value


def _optional_bool(payload: dict[str, Any], key: str, default: bool) -> bool:
    value = payload.get(key, default)
    if not isinstance(value, bool):
        raise ValueError(f"crawl plugin config field {key!r} must be a boolean")
    return value


def _str_tuple(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if not isinstance(value, (list, tuple)) or any(not isinstance(item, str) or not item for item in value):
        raise ValueError("crawl plugin route fields must be strings or lists of non-empty strings")
    return tuple(value)
