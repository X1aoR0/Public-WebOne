"""Default crawl plugin that delegates to the configured FetchBackend."""

from __future__ import annotations

from dataclasses import dataclass

from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins.base import PluginFetchResult
from fetcher.models import CrawlRequest


@dataclass(frozen=True)
class DefaultHttpPlugin:
    """默认抓取插件：按 request profile 准备请求，然后交给 backend。"""

    name: str = "default_http"

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        prepared = context.request_profile_registry.prepare(request)
        backend = context.get_backend(context.backend.name)
        result = await backend.fetch(prepared)
        return PluginFetchResult(plugin_name=self.name, crawl_result=result)
