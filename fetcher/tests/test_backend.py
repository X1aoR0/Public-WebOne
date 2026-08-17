from __future__ import annotations

from dataclasses import dataclass

import pytest

from fetcher.backend import BackendRegistry, UnknownBackendError
from fetcher.models import CrawlRequest, CrawlResult


@dataclass
class DummyBackend:
    """用于测试注册表行为的最小假后端，不依赖真实 crawler。"""

    name: str = "dummy"

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        # 注册表测试只需要一个满足 FetchBackend 形状的对象。
        return CrawlResult(request=request, success=False, error_message="not implemented")


def test_registry_registers_and_gets_backend() -> None:
    registry = BackendRegistry()

    registry.register("dummy", DummyBackend)

    backend = registry.get("dummy")

    assert isinstance(backend, DummyBackend)
    assert backend.name == "dummy"


def test_registry_normalizes_backend_names() -> None:
    registry = BackendRegistry()

    registry.register("  Dummy  ", DummyBackend)

    assert registry.list_names() == ["dummy"]
    assert isinstance(registry.get("DUMMY"), DummyBackend)


def test_registry_sorts_backend_names() -> None:
    registry = BackendRegistry()

    registry.register("scrapy", lambda: DummyBackend("scrapy"))
    registry.register("crawlee", lambda: DummyBackend("crawlee"))

    assert registry.list_names() == ["crawlee", "scrapy"]


def test_unknown_backend_error_includes_available_names() -> None:
    registry = BackendRegistry()
    registry.register("crawlee", lambda: DummyBackend("crawlee"))

    with pytest.raises(UnknownBackendError) as exc_info:
        registry.get("missing")

    assert exc_info.value.name == "missing"
    assert exc_info.value.available == ["crawlee"]
    assert "unknown backend 'missing'" in str(exc_info.value)
    assert "available backends: crawlee" in str(exc_info.value)


def test_empty_backend_name_is_rejected() -> None:
    registry = BackendRegistry()

    with pytest.raises(ValueError, match="backend name must not be empty"):
        registry.register(" ", DummyBackend)
