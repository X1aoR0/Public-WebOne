"""安徽大学官网 Playwright 抓取插件。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from fetcher.crawl.plugins.playwright_render import GenericPlaywrightRenderPlugin
from fetcher.models import CrawlRequest

if TYPE_CHECKING:
    from playwright.async_api import Page, Response


@dataclass(frozen=True)
class AhuHomeRenderPlugin(GenericPlaywrightRenderPlugin):
    """安徽大学官网首页插件。

    `https://www.ahu.edu.cn/` 首包只有瑞数脚本和空 body，需要让真实浏览器
    执行脚本后等待首页 DOM 被写入，再取渲染后的 HTML。
    """

    name: str = "ahu_home_render"

    async def after_goto(
        self,
        page: "Page",
        response: "Response | None",
        request: CrawlRequest,
    ) -> None:
        timeout_ms = int(request.timeout_seconds * 1000)
        await page.wait_for_selector("body.main", timeout=timeout_ms)
        await page.wait_for_selector("#header.wrapper.header", timeout=timeout_ms)
        await page.wait_for_selector("#nav.wrapper.nav.wp-navi", timeout=timeout_ms)
        await page.wait_for_selector(".banner.clearfix", timeout=timeout_ms)
        await page.wait_for_function(
            """() => document.querySelectorAll("#nav a[href], #header a[href]").length >= 30""",
            timeout=timeout_ms,
        )
        # 首页存在懒加载区域，轻微滚动一次再等网络稳定，尽量拿到更多新闻列表链接。
        await page.mouse.wheel(0, 900)
        await page.wait_for_load_state("networkidle", timeout=timeout_ms)
