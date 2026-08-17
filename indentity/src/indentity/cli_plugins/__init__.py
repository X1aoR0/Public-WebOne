"""Built-in CLI plugins."""

from __future__ import annotations

from indentity.cli_plugins.base import CapturedSession, IdentityCliPlugin, LoginContext
from indentity.cli_plugins.default import DefaultCliPlugin
from indentity.cli_plugins.zhihu import ZhihuCliPlugin


def get_cli_plugin(name: str) -> IdentityCliPlugin:
    plugins: dict[str, IdentityCliPlugin] = {
        "default": DefaultCliPlugin(),
        "zhihu": ZhihuCliPlugin(),
    }
    normalized = name.strip().lower()
    try:
        return plugins[normalized]
    except KeyError as exc:
        raise ValueError(f"unknown identity CLI plugin: {name}") from exc


__all__ = [
    "CapturedSession",
    "DefaultCliPlugin",
    "IdentityCliPlugin",
    "LoginContext",
    "ZhihuCliPlugin",
    "get_cli_plugin",
]
