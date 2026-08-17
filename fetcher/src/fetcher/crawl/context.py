"""Runtime context exposed to crawl plugins."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Mapping

from fetcher.backend import FetchBackend
from fetcher.request.profiles import RequestProfileRegistry


@dataclass(frozen=True)
class CrawlContext:
    """插件执行时可使用的 Fetcher 能力集合。
    # 也就是插件运行时能拿到的能力集合

    这里暴露 backend 集合和 request profile。RawStorage、Kafka、Frontier
    状态仍然由 Fetcher Core 管，避免插件绕过统一生命周期。
    """

    backend: FetchBackend
    request_profile_registry: RequestProfileRegistry
    backends: Mapping[str, FetchBackend] | None = None

    def __post_init__(self) -> None:
        if self.backends is None:
            object.__setattr__(self, "backends", MappingProxyType({self.backend.name: self.backend}))

    def get_backend(self, name: str) -> FetchBackend:
        """按名称取本批次已打开的 backend。"""

        assert self.backends is not None
        try:
            return self.backends[name]
        except KeyError as exc:
            available = ", ".join(sorted(self.backends))
            raise KeyError(f"backend {name!r} is not available in crawl context; available: {available}") from exc
