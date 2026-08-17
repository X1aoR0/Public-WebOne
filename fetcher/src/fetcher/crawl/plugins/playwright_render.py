"""Playwright crawl plugin base classes for JavaScript-rendered sites."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING
from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins.base import PluginFetchResult
from fetcher.models import CrawlRequest

if TYPE_CHECKING:
    from playwright.async_api import Page, Response


@dataclass(frozen=True)
class GenericPlaywrightRenderPlugin:
    """通用 Playwright 渲染插件。

    这里故意不做 JSON 编排 DSL。不同站点可以继承这个类并重写 after_goto()，
    把等待、点击、滚动、挑战页处理等逻辑直接写在 Python 插件里。
    """

    name: str = "generic_playwright_render"
    wait_selector: str | None = None

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        """使用 Playwright 渲染页面，并返回统一 CrawlResult。"""

        # prepared是套
        prepared = context.request_profile_registry.prepare(request)
        if self.wait_selector is not None and prepared.wait_selector is None:
            prepared = prepared.model_copy(update={"wait_selector": self.wait_selector})
        backend = context.get_backend("playwright")
        result = await backend.render_page(prepared, self._handle_page)
        return PluginFetchResult(plugin_name=self.name, crawl_result=result)

    async def _handle_page(
        self,
        page: "Page",
        response: "Response | None",
        request: CrawlRequest,
    ) -> bytes | str | None:
        """PlaywrightBackend 调用的页面处理入口。"""

        await self.after_goto(page, response, request)
        # 取页面数据
        return await page.content()

    async def after_goto(
        self,
        page: "Page",
        response: "Response | None",
        request: CrawlRequest,
    ) -> None:
        """站点插件覆写这里，写死该站点的等待、滚动、点击和挑战页处理逻辑。"""
        # after_goto就是插件逻辑，
        timeout_ms = int(request.timeout_seconds * 1000)
        if request.wait_selector:
            await page.wait_for_selector(request.wait_selector, timeout=timeout_ms)
            return
        await page.wait_for_load_state("networkidle", timeout=timeout_ms)
