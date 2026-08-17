"""内置 Fetcher backend 包。"""

from __future__ import annotations

from fetcher.backend import register_backend
from fetcher.backends.aiohttp import AioHttpBackend
from fetcher.backends.crawlee import CrawleeBackend
from fetcher.backends.playwright import PlaywrightBackend

# Backend注册
def register_builtin_backends() -> None:
    """注册随 WebOne Fetcher 一起发布的内置 backend。"""

    # 这里注册内置后端。后续新增 Scrapy/Firecrawl backend 时，
    # 继续在这里注册内置实现；第三方插件再考虑 Python entry points。
    register_backend(AioHttpBackend.name, AioHttpBackend)
    register_backend(CrawleeBackend.name, CrawleeBackend)
    register_backend(PlaywrightBackend.name, PlaywrightBackend)
