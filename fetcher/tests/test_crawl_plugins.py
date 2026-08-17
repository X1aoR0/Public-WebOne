from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from fetcher.crawl.config import load_crawl_plugin_router
from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins import (
    AhuHomeRenderPlugin,
    DefaultHttpPlugin,
    GenericPlaywrightRenderPlugin,
    ZhihuIdentityPlugin,
)
from fetcher.crawl.plugins.zhihu import (
    _firefox_command,
    _require_headless_environment,
    _require_ready_page,
    _window_profile,
)
from fetcher.crawl.router import CrawlPluginRouter, PluginRouteRule
from fetcher.identity import IdentityBundle
from fetcher.models import CrawlRequest, CrawlResult, FetchMode, RawDocumentMetadata
from fetcher.request.profiles import DomainRequestProfile, RequestProfile, RequestProfileRegistry


def test_plugin_route_rule_matches_domain_subdomain_and_path() -> None:
    rule = PluginRouteRule(
        plugin_name="default_http",
        domains=("example.com",),
        path_prefixes=("/news/",),
    )

    assert rule.matches(CrawlRequest(url="https://www.example.com/news/1"))
    assert not rule.matches(CrawlRequest(url="https://badexample.com/news/1"))
    assert not rule.matches(CrawlRequest(url="https://www.example.com/about"))


def test_plugin_router_picks_highest_priority_match() -> None:
    low = _NamedPlugin("low")
    high = _NamedPlugin("high")
    router = CrawlPluginRouter(
        plugins={"low": low, "high": high, "default_http": DefaultHttpPlugin()},
        rules=(
            PluginRouteRule(plugin_name="low", domains=("example.com",), priority=1),
            PluginRouteRule(plugin_name="high", domains=("example.com",), priority=10),
        ),
    )

    plugin = router.resolve(CrawlRequest(url="https://example.com/"))

    assert plugin is high


def test_load_crawl_plugin_router_from_json(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps(
            {
                "default_plugin": "default_http",
                "rules": [
                    {
                        "plugin": "default_http",
                        "domains": ["example.com"],
                        "path_prefixes": ["/news/"],
                        "priority": 5,
                        "include_subdomains": False,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    router = load_crawl_plugin_router(config_path)

    assert router.resolve(CrawlRequest(url="https://example.com/news/1")).name == "default_http"
    assert router.resolve(CrawlRequest(url="https://example.com/about")).name == "default_http"
    assert router.rules[0].include_subdomains is False
    assert not router.rules[0].matches(CrawlRequest(url="https://www.example.com/news/1"))


def test_load_crawl_plugin_router_defaults_to_generic_playwright() -> None:
    router = load_crawl_plugin_router(None)

    plugin = router.resolve(CrawlRequest(url="https://example.com/"))

    assert isinstance(plugin, GenericPlaywrightRenderPlugin)
    assert plugin.name == "generic_playwright_render"


def test_load_crawl_plugin_router_config_defaults_to_generic_playwright(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps({"rules": [{"plugin": "default_http", "domains": ["static.example.com"]}]}),
        encoding="utf-8",
    )

    router = load_crawl_plugin_router(config_path)

    assert router.resolve(CrawlRequest(url="https://dynamic.example.com/")).name == "generic_playwright_render"
    assert router.resolve(CrawlRequest(url="https://static.example.com/")).name == "default_http"


def test_load_crawl_plugin_router_rejects_unknown_plugin(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps({"rules": [{"plugin": "missing", "domains": ["example.com"]}]}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="unknown crawl plugin"):
        load_crawl_plugin_router(config_path)


def test_load_crawl_plugin_router_registers_builtin_playwright_plugin(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps({"rules": [{"plugin": "generic_playwright_render", "domains": ["example.com"]}]}),
        encoding="utf-8",
    )

    router = load_crawl_plugin_router(config_path)

    plugin = router.resolve(CrawlRequest(url="https://example.com/a"))
    assert isinstance(plugin, GenericPlaywrightRenderPlugin)


def test_load_crawl_plugin_router_registers_ahu_plugin(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps({"rules": [{"plugin": "ahu_home_render", "domains": ["ahu.edu.cn"]}]}),
        encoding="utf-8",
    )

    router = load_crawl_plugin_router(config_path)

    plugin = router.resolve(CrawlRequest(url="https://www.ahu.edu.cn/"))
    assert isinstance(plugin, AhuHomeRenderPlugin)
    assert plugin.name == "ahu_home_render"


def test_load_crawl_plugin_router_registers_zhihu_plugin(tmp_path: Path) -> None:
    config_path = tmp_path / "plugins.json"
    config_path.write_text(
        json.dumps({"rules": [{"plugin": "zhihu_identity", "domains": ["zhihu.com"]}]}),
        encoding="utf-8",
    )

    router = load_crawl_plugin_router(config_path)

    plugin = router.resolve(CrawlRequest(url="https://www.zhihu.com/question/1"))
    assert isinstance(plugin, ZhihuIdentityPlugin)
    assert plugin.name == "zhihu_identity"


def test_zhihu_plugin_acquires_runs_and_releases_identity() -> None:
    identity_client = _FakeIdentityClient()
    runner = _FakeIdentityRunner()
    plugin = ZhihuIdentityPlugin(identity_client=identity_client, runner=runner)
    backend = _NamedPlugin("unused-backend")
    context = CrawlContext(
        backend=backend,
        backends={"unused-backend": backend},
        request_profile_registry=RequestProfileRegistry(),
    )

    result = asyncio.run(plugin.fetch(context, CrawlRequest(url="https://www.zhihu.com/question/1")))

    assert result.plugin_name == "zhihu_identity"
    assert result.crawl_result.success is True
    assert identity_client.acquired == ["zhihu"]
    assert identity_client.released == ["zhihu-001"]
    assert runner.seen_bundle is identity_client.bundle


def test_zhihu_ready_page_guard_rejects_challenge_shell() -> None:
    with pytest.raises(RuntimeError, match="did not finish rendering"):
        _require_ready_page(
            {
                "readiness": {
                    "stable": False,
                    "state": {"hasChallenge": True, "htmlLength": 705},
                }
            }
        )


def test_zhihu_ready_page_guard_accepts_stable_dom() -> None:
    _require_ready_page(
        {
            "readiness": {
                "stable": True,
                "state": {"hasChallenge": False, "hasRoot": True, "htmlLength": 213056},
            }
        }
    )


def test_zhihu_firefox_command_keeps_gui_startup_unchanged(tmp_path: Path) -> None:
    command = _firefox_command(
        firefox=Path("/Applications/Firefox.app/firefox"),
        profile_dir=tmp_path,
        bidi_port=9337,
        headless=False,
        window=_window_profile({}),
    )

    assert "--headless" not in command
    assert command[-1] == "about:blank"


def test_zhihu_firefox_command_uses_headless_without_explicit_start_url(tmp_path: Path) -> None:
    command = _firefox_command(
        firefox=Path("/Applications/Firefox.app/firefox"),
        profile_dir=tmp_path,
        bidi_port=9337,
        headless=True,
        window={
            "inner_width": 1280,
            "inner_height": 648,
            "outer_width": 1280,
            "outer_height": 732,
            "backing_scale": 2,
        },
    )

    assert command[1:6] == ["--headless", "--width", "1280", "--height", "732"]
    assert "about:blank" not in command


def test_zhihu_headless_environment_guard_accepts_aligned_profile() -> None:
    fingerprint = {
        "identity": {"user_agent": "Firefox profile"},
        "screen": {
            "width": 1920,
            "height": 1080,
            "avail_width": 1920,
            "avail_height": 1040,
            "device_pixel_ratio": 1,
        },
        "window": {
            "inner_width": 1280,
            "inner_height": 648,
            "outer_width": 1280,
            "outer_height": 732,
            "screen_x": 4,
            "screen_y": 30,
        },
    }
    page = {
        "browserEnvironment": {
            "navigator": {"userAgent": "Firefox profile", "webdriver": False},
            "screen": {
                "width": 1920,
                "height": 1080,
                "availWidth": 1920,
                "availHeight": 1040,
            },
            "window": {
                "innerWidth": 1280,
                "innerHeight": 648,
                "outerWidth": 1280,
                "outerHeight": 732,
                "screenX": 4,
                "screenY": 30,
                "devicePixelRatio": 1,
            },
        }
    }

    _require_headless_environment(page, fingerprint, _window_profile(fingerprint))


def test_zhihu_headless_environment_guard_rejects_window_mismatch() -> None:
    fingerprint = {
        "identity": {"user_agent": "Firefox profile"},
        "screen": {
            "width": 1920,
            "height": 1080,
            "avail_width": 1920,
            "avail_height": 1040,
            "device_pixel_ratio": 1,
        },
        "window": {
            "inner_width": 1280,
            "inner_height": 648,
            "outer_width": 1280,
            "outer_height": 732,
            "screen_x": 4,
            "screen_y": 30,
        },
    }
    page = {
        "browserEnvironment": {
            "navigator": {"userAgent": "Firefox profile", "webdriver": False},
            "screen": {
                "width": 1920,
                "height": 1080,
                "availWidth": 1920,
                "availHeight": 1040,
            },
            "window": {
                "innerWidth": 1280,
                "innerHeight": 648,
                "outerWidth": 1280,
                "outerHeight": 936,
                "screenX": 4,
                "screenY": 4,
                "devicePixelRatio": 1,
            },
        }
    }

    with pytest.raises(RuntimeError, match="headless browser environment mismatch"):
        _require_headless_environment(page, fingerprint, _window_profile(fingerprint))


def test_plugin_router_opens_and_closes_unique_lifecycle_plugins() -> None:
    plugin = _LifecyclePlugin("with-lifecycle")
    router = CrawlPluginRouter(
        plugins={
            "with-lifecycle": plugin,
            "alias": plugin,
            "default_http": DefaultHttpPlugin(),
        },
        rules=(PluginRouteRule(plugin_name="with-lifecycle", domains=("example.com",), priority=10),),
    )

    asyncio.run(router.open())
    asyncio.run(router.close())

    assert plugin.open_count == 1
    assert plugin.close_count == 1


def test_generic_playwright_render_plugin_uses_context_playwright_backend_and_request_profile() -> None:
    runtime = _FakeRenderRuntime()
    plugin = GenericPlaywrightRenderPlugin(wait_selector="#ready")
    backend = _NamedPlugin("unused-backend")
    context = CrawlContext(
        backend=backend,
        backends={"unused-backend": backend, "playwright": runtime},
        request_profile_registry=RequestProfileRegistry(
            domain_profiles=(
                DomainRequestProfile(
                    domain="example.com",
                    profile=RequestProfile(headers={"User-Agent": "render-agent"}),
                ),
            )
        ),
    )

    result = asyncio.run(plugin.fetch(context, CrawlRequest(url="https://example.com/a")))

    assert result.plugin_name == "generic_playwright_render"
    assert runtime.seen_request is not None
    assert runtime.seen_request.headers["User-Agent"] == "render-agent"
    assert runtime.seen_request.wait_selector == "#ready"
    assert result.crawl_result.success is True


class _NamedPlugin:
    def __init__(self, name: str) -> None:
        self.name = name

    async def fetch(self, context: CrawlContext, request: CrawlRequest):
        metadata = RawDocumentMetadata(
            url=request.url,
            final_url=request.url,
            fetch_mode=FetchMode.HTTP,
            status_code=200,
            elapsed_ms=1,
            fetched_at=datetime(2026, 8, 4, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            success=True,
        )


class _LifecyclePlugin(_NamedPlugin):
    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.open_count = 0
        self.close_count = 0

    async def open(self) -> None:
        self.open_count += 1

    async def close(self) -> None:
        self.close_count += 1


class _FakeRenderRuntime:
    def __init__(self) -> None:
        self.seen_request: CrawlRequest | None = None

    async def open(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def render_page(self, request: CrawlRequest, page_handler=None) -> CrawlResult:
        self.seen_request = request
        metadata = RawDocumentMetadata(
            url=request.url,
            final_url=request.url,
            fetch_mode=FetchMode.RENDER,
            status_code=200,
            elapsed_ms=1,
            fetched_at=datetime(2026, 8, 5, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>render</title>",
            success=True,
        )


class _FakeIdentityClient:
    def __init__(self) -> None:
        self.bundle = IdentityBundle(
            identity_id="zhihu-001",
            site_key="zhihu",
            owner_instance_id="browser-001",
            updated_at="2026-08-12T12:00:00",
            upstream_proxy={
                "name": "proxy-a",
                "type": "trojan",
                "server": "proxy.example.com",
                "port": 443,
            },
            fingerprint_profile_json='{"schema_version":1}',
            session_json='{"cookies":[],"origins":[]}',
        )
        self.acquired: list[str] = []
        self.released: list[str] = []

    def acquire(self, *, site_key: str, instance_id: str):
        del instance_id
        self.acquired.append(site_key)
        return self.bundle

    def release(self, *, identity_id: str, instance_id: str) -> None:
        del instance_id
        self.released.append(identity_id)


class _FakeIdentityRunner:
    def __init__(self) -> None:
        self.seen_bundle: IdentityBundle | None = None

    async def fetch(self, *, context: CrawlContext, request: CrawlRequest, bundle: IdentityBundle):
        del context
        self.seen_bundle = bundle
        metadata = RawDocumentMetadata(
            url=request.url,
            final_url=request.url,
            fetch_mode=FetchMode.RENDER,
            status_code=200,
            elapsed_ms=1,
            fetched_at=datetime(2026, 8, 4, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>zhihu</title>",
            success=True,
        )
