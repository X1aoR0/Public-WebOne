from __future__ import annotations

from fetcher.models import CrawlRequest
from fetcher.request.profiles import (
    DEFAULT_BROWSER_HEADERS,
    DomainRequestProfile,
    RequestProfile,
    RequestProfileRegistry,
)


def test_request_profile_applies_browser_like_headers() -> None:
    request = CrawlRequest(url="https://example.com/page")

    prepared = RequestProfile().apply(request)

    assert prepared.headers["User-Agent"].startswith("Mozilla/5.0")
    assert prepared.headers["Accept"] == DEFAULT_BROWSER_HEADERS["Accept"]
    assert prepared.headers["Accept-Language"] == "zh-CN,zh;q=0.9,en;q=0.8"
    assert prepared.headers["Upgrade-Insecure-Requests"] == "1"


def test_request_profile_keeps_explicit_request_headers() -> None:
    request = CrawlRequest(
        url="https://example.com/page",
        headers={"User-Agent": "custom-agent", "X-Test": "1"},
    )

    prepared = RequestProfile().apply(request)

    assert prepared.headers["User-Agent"] == "custom-agent"
    assert prepared.headers["X-Test"] == "1"
    assert prepared.headers["Accept"] == DEFAULT_BROWSER_HEADERS["Accept"]


def test_request_profile_registry_matches_domain_and_subdomain() -> None:
    registry = RequestProfileRegistry(
        domain_profiles=(
            DomainRequestProfile(
                domain="example.com",
                profile=RequestProfile(headers={"User-Agent": "example-agent"}),
            ),
        )
    )

    prepared = registry.prepare(CrawlRequest(url="https://www.example.com/page"))

    assert prepared.headers == {"User-Agent": "example-agent"}


def test_request_profile_registry_falls_back_to_default_profile() -> None:
    registry = RequestProfileRegistry(
        domain_profiles=(
            DomainRequestProfile(
                domain="example.com",
                profile=RequestProfile(headers={"User-Agent": "example-agent"}),
            ),
        ),
        default_profile=RequestProfile(headers={"User-Agent": "default-agent"}),
    )

    prepared = registry.prepare(CrawlRequest(url="https://other.test/page"))

    assert prepared.headers == {"User-Agent": "default-agent"}
