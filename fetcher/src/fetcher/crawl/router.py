"""Route CrawlRequest objects to crawl plugins."""

from __future__ import annotations

from dataclasses import dataclass, field
from urllib.parse import urlsplit

from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins import CrawlPlugin, CrawlPluginLifecycle, DefaultHttpPlugin, PluginFetchResult
from fetcher.models import CrawlRequest

# 插件路由协议
@dataclass(frozen=True)
class PluginRouteRule:
    """一条 domain/path 到插件的路由规则。"""

    plugin_name: str
    # 这条规则匹配哪些domain
    domains: tuple[str, ...] = ()
    # 这条规则匹配哪些path前缀
    path_prefixes: tuple[str, ...] = ("/",)
    # 规则优先级
    priority: int = 0
    # 是否匹配子域名
    include_subdomains: bool = True

    # 匹配逻辑是
    def matches(self, request: CrawlRequest) -> bool:
        parsed = urlsplit(str(request.url))
        host = (parsed.hostname or "").lower()
        path = parsed.path or "/"
        return self._matches_domain(host) and self._matches_path(path)

    def _matches_domain(self, host: str) -> bool:
        if not self.domains:
            return True
        for domain in self.domains:
            normalized = domain.lower()
            if host == normalized:
                return True
            if self.include_subdomains and host.endswith(f".{normalized}"):
                return True
        return False

    def _matches_path(self, path: str) -> bool:
        return any(path.startswith(prefix) for prefix in self.path_prefixes)


@dataclass(frozen=True)
class CrawlPluginRouter:
    """按规则选择抓取插件；没有匹配规则时走默认插件。"""

    plugins: dict[str, CrawlPlugin] = field(default_factory=lambda: {"default_http": DefaultHttpPlugin()})
    rules: tuple[PluginRouteRule, ...] = ()
    default_plugin_name: str = "default_http"

    def __post_init__(self) -> None:
        if self.default_plugin_name not in self.plugins:
            raise ValueError(f"unknown default crawl plugin: {self.default_plugin_name}")
        for rule in self.rules:
            if rule.plugin_name not in self.plugins:
                raise ValueError(f"unknown crawl plugin in route rule: {rule.plugin_name}")

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        plugin = self.resolve(request)
        return await plugin.fetch(context, request)

    async def open(self) -> None:
        """批处理开始前初始化各插件自持资源。"""

        for plugin in self._unique_plugins():
            if isinstance(plugin, CrawlPluginLifecycle):
                await plugin.open()

    async def close(self) -> None:
        """批处理结束后释放各插件自持资源。"""

        for plugin in self._unique_plugins():
            if isinstance(plugin, CrawlPluginLifecycle):
                await plugin.close()

    # 按优先级便利规则
    def resolve(self, request: CrawlRequest) -> CrawlPlugin:
        for rule in sorted(self.rules, key=lambda item: item.priority, reverse=True):
            if rule.matches(request):
                return self.plugins[rule.plugin_name]
        return self.plugins[self.default_plugin_name]

    def _unique_plugins(self) -> tuple[CrawlPlugin, ...]:
        """按实例去重，避免同一个插件被多个名称引用时重复 open/close。"""

        seen: set[int] = set()
        unique: list[CrawlPlugin] = []
        for plugin in self.plugins.values():
            instance_id = id(plugin)
            if instance_id in seen:
                continue
            seen.add(instance_id)
            unique.append(plugin)
        return tuple(unique)
