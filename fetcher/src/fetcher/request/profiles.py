"""Domain-scoped request profiles for Fetcher HTTP requests."""

from __future__ import annotations

from dataclasses import dataclass, field
from urllib.parse import urlsplit

from fetcher.models import CrawlRequest

#默认浏览器Header
DEFAULT_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Upgrade-Insecure-Requests": "1",
}


@dataclass(frozen=True)
class RequestProfile:
    """一组可复用的请求头配置。"""

    headers: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_BROWSER_HEADERS))

    def apply(self, request: CrawlRequest) -> CrawlRequest:
        """返回合并 profile headers 后的新 CrawlRequest。"""
        return request.model_copy(update={"headers": {**self.headers, **request.headers}})

# dmain级的 Profile匹配
@dataclass(frozen=True)
class DomainRequestProfile:
    """按 domain 绑定的请求 profile。"""

    domain: str
    profile: RequestProfile
    include_subdomains: bool = True

    def matches(self, url: str) -> bool:
        host = _host(url)
        domain = self.domain.lower()
        if host == domain:
            return True
        return self.include_subdomains and host.endswith(f".{domain}")


# Domain级Profile注册中心
# 显然默认只走Default
@dataclass(frozen=True)
class RequestProfileRegistry:
    """根据 URL 选择请求 profile。"""

    domain_profiles: tuple[DomainRequestProfile, ...] = ()
    default_profile: RequestProfile = field(default_factory=RequestProfile)

    def prepare(self, request: CrawlRequest) -> CrawlRequest:
        """按 domain 选择 profile，并合并到 request headers。"""
        url = str(request.url)
        for domain_profile in self.domain_profiles:
            if domain_profile.matches(url):
                return domain_profile.profile.apply(request)
        return self.default_profile.apply(request)


def _host(url: str) -> str:
    parsed = urlsplit(url)
    return (parsed.hostname or "").lower()
