"""Crawl plugin protocol."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from fetcher.models import CrawlRequest, CrawlResult

if TYPE_CHECKING:
    from fetcher.crawl.context import CrawlContext

# 以下是插件接口协议

@dataclass(frozen=True)
class PluginFetchResult:
    """插件抓取结果，保留插件名用于后续观测与调试。"""

    plugin_name: str
    crawl_result: CrawlResult


@runtime_checkable
class CrawlPlugin(Protocol):
    """URL 抓取编排插件协议。"""

    @property
    def name(self) -> str:
        """插件稳定名称，用于配置、日志和调试。"""

    async def fetch(self, context: "CrawlContext", request: CrawlRequest) -> PluginFetchResult:
        """执行一次 URL 抓取流程。"""


@runtime_checkable
class CrawlPluginLifecycle(Protocol):
    """插件可选生命周期协议。"""

    async def open(self) -> None:
        """可选：批处理开始前初始化插件自持资源，如 Playwright browser。"""

    async def close(self) -> None:
        """可选：批处理结束后释放插件自持资源。"""
