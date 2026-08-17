"""Built-in crawl plugins."""

from fetcher.crawl.plugins.ahu import AhuHomeRenderPlugin
from fetcher.crawl.plugins.base import CrawlPlugin, CrawlPluginLifecycle, PluginFetchResult
from fetcher.crawl.plugins.default_http import DefaultHttpPlugin
from fetcher.crawl.plugins.playwright_render import GenericPlaywrightRenderPlugin
from fetcher.crawl.plugins.zhihu import ZhihuIdentityPlugin

__all__ = [
    "AhuHomeRenderPlugin",
    "CrawlPlugin",
    "CrawlPluginLifecycle",
    "DefaultHttpPlugin",
    "GenericPlaywrightRenderPlugin",
    "ZhihuIdentityPlugin",
    "PluginFetchResult",
]
