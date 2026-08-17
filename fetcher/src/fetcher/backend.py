"""Fetcher 运行时的后端插件边界。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Protocol, runtime_checkable

from fetcher.models import CrawlRequest, CrawlResult


@runtime_checkable
class FetchBackend(Protocol):
    """具体 Fetcher 后端需要实现的协议。

    后端负责封装 Crawlee、Scrapy、aiohttp 等具体运行时。WebOne 其他模块
    只依赖这个协议和 WebOne 自己的 crawl model，不直接依赖框架内部的
    request/response 对象。
    """

    @property
    def name(self) -> str:
        """CLI 和配置里使用的稳定后端名称。"""

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        """抓取一个请求，并返回 WebOne crawl result。"""

    async def open(self) -> None:
        """可选：在一批并发抓取前初始化可复用资源（如 aiohttp session）。

        default_registry 里的后端不一定实现这个方法。调用方（worker）应把它
        当成可选钩子：不存在或不实现时，直接跳过即可。session 必须绑定到调用
        open() 时所在的 event loop，因此生命周期应与一个 batch 对齐。
        """

    async def close(self) -> None:
        """可选：在一批抓取结束后释放 open() 创建的可复用资源。"""


BackendFactory = Callable[[], FetchBackend]


class UnknownBackendError(ValueError):
    """请求的后端名称未注册时抛出。"""

    def __init__(self, name: str, available: list[str]) -> None:
        self.name = name
        self.available = available
        if available:
            message = f"unknown backend {name!r}; available backends: {', '.join(available)}"
        else:
            message = f"unknown backend {name!r}; no backends are registered"
        super().__init__(message)


class BackendRegistry:
    """轻量的进程内后端注册表。

    第一版刻意保持简单。后续如果 WebOne 需要第三方插件，可以把底层实现
    替换成 Python entry points，而调用方仍然只使用 register/get/list。
    """

    def __init__(self) -> None:
        self._factories: dict[str, BackendFactory] = {}

    def register(self, name: str, factory: BackendFactory) -> None:
        # 存 factory 而不是实例，避免 Crawlee/Playwright 这类重运行时在注册阶段就初始化。
        # 只有真正选择某个 backend 执行 crawl 时，才创建具体实例。
        normalized = _normalize_name(name)
        self._factories[normalized] = factory

    def get(self, name: str) -> FetchBackend:
        normalized = _normalize_name(name)
        try:
            factory = self._factories[normalized]
        except KeyError as exc:
            raise UnknownBackendError(normalized, self.list_names()) from exc
        return factory()

    def list_names(self) -> list[str]:
        return sorted(self._factories)


default_registry = BackendRegistry()


def register_backend(name: str, factory: BackendFactory) -> None:
    """向 CLI 使用的进程级注册表注册后端。"""

    default_registry.register(name, factory)


def get_backend(name: str) -> FetchBackend:
    """从进程级注册表创建并返回一个后端实例。"""

    return default_registry.get(name)


def list_backends() -> list[str]:
    """列出进程级注册表里可用的后端名称。"""

    return default_registry.list_names()


def _normalize_name(name: str) -> str:
    normalized = name.strip().lower()
    if not normalized:
        raise ValueError("backend name must not be empty")
    return normalized
