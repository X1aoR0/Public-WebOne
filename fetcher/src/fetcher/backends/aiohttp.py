"""Aiohttp-based HTTP backend with explicit request lifecycle control."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from hashlib import sha256
import time
from typing import TYPE_CHECKING, Any

from fetcher.extract import extract_links
from fetcher.models import CrawlRequest, CrawlResult, FetchErrorType, FetchMode, RawDocumentMetadata
from fetcher.request.signing import SignerRegistry

if TYPE_CHECKING:
    import aiohttp

# 新增的aiohttp后端，后面不再用Crawlee了
@dataclass(frozen=True)
class AioHttpBackend:
    """使用 aiohttp 执行普通 HTTP 抓取。"""

    name: str = "aiohttp"
    signer_registry: SignerRegistry = field(default_factory=SignerRegistry)
    # 全局链接池上线
    connector_limit: int = 100
    connector_limit_per_host: int = 10
    ttl_dns_cache: int = 300
    # 运行期共享 session 容器：open() 建、close() 关。
    # frozen dataclass 用一个 init=False/compare=False 的 dict 存运行期句柄，
    # 既能跨多次 fetch 复用同一个 ClientSession，又不破坏 frozen 的 hash/eq。
    # - init=False — 不进 __init__ 参数,构造 backend 时不用传。
    # - compare=False — 不参与 __eq__,两个 backend 相不相等跟运行期 session 无关。
    # - repr=False — 不打印到 repr,日志里不会泄漏 session 对象。
    _runtime: dict[str, Any] = field(default_factory=dict, init=False, compare=False, repr=False)

    async def open(self) -> None:
        """创建可跨多次 fetch 复用的 ClientSession，让连接池与 keep-alive 生效。"""
        import aiohttp

        # 先关旧的，避免句柄泄漏。
        await self.close()
        connector = aiohttp.TCPConnector(
            limit=self.connector_limit,
            limit_per_host=self.connector_limit_per_host,
            ttl_dns_cache=self.ttl_dns_cache,
        )
        # session 保存在runtime里
        self._runtime["session"] = aiohttp.ClientSession(connector=connector)

    async def close(self) -> None:
        """关闭 open() 创建的共享 session。"""
        session = self._runtime.pop("session", None)
        if session is not None:
            await session.close()

    # 请求生命周期
    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        """抓取单个 URL，并返回 WebOne CrawlResult。"""

        import aiohttp
        # 调用签名中心，生产签名
        prepared_request = self.signer_registry.prepare(request)
        started_at = time.perf_counter()

        # 设置超时时间；session 级别只管连接池，超时按每个请求单独控制。
        timeout = aiohttp.ClientTimeout(total=prepared_request.timeout_seconds)

        shared_session = self._runtime.get("session")
        try:
            if shared_session is not None:
                # 复用 open() 建的共享 session：连接池 + keep-alive 生效。
                return await self._fetch_with_session(
                    shared_session, prepared_request, request, started_at, timeout
                )
            # 没有 open() 时退化为临时 session，保证单次 fetch 也能直接用。
            connector = aiohttp.TCPConnector(
                limit=self.connector_limit,
                limit_per_host=self.connector_limit_per_host,
                ttl_dns_cache=self.ttl_dns_cache,
            )
            async with aiohttp.ClientSession(connector=connector) as session:
                return await self._fetch_with_session(
                    session, prepared_request, request, started_at, timeout
                )
        except TimeoutError as exc:
            return _error_result(request, started_at, FetchErrorType.TIMEOUT, str(exc))
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            return _error_result(request, started_at, FetchErrorType.NETWORK_ERROR, str(exc))

    async def _fetch_with_session(
        self,
        session: "aiohttp.ClientSession",
        prepared_request: CrawlRequest,
        request: CrawlRequest,
        started_at: float,
        timeout: "aiohttp.ClientTimeout",
    ) -> CrawlResult:
        """在给定 session 上执行一次请求并组装 CrawlResult。"""
        async with session.request(
            prepared_request.method,
            str(prepared_request.url),
            headers=prepared_request.headers,
            timeout=timeout,
        ) as response:
            body = await response.read()
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            content_type = response.headers.get("content-type", "")
            final_url = str(response.url)
            status_code = response.status
            error_type = _classify_status_code(status_code)
            links = (
                extract_links(body.decode("utf-8", errors="replace"), final_url)
                if _is_html_content(content_type)
                else []
            )
            metadata = RawDocumentMetadata(
                url=str(request.url),
                final_url=final_url,
                fetch_mode=FetchMode.HTTP,
                status_code=status_code,
                content_type=content_type,
                elapsed_ms=elapsed_ms,
                body_sha256=sha256(body).hexdigest(),
                body_bytes=len(body),
                links=links,
                error_type=error_type,
            )
            return CrawlResult(
                request=request,
                metadata=metadata,
                body=body if error_type is None else None,
                success=error_type is None,
                error_message=None if error_type is None else f"HTTP {status_code}",
            )


def _error_result(
    request: CrawlRequest,
    started_at: float,
    error_type: FetchErrorType,
    message: str,
) -> CrawlResult:
    elapsed_ms = round((time.perf_counter() - started_at) * 1000)
    return CrawlResult(
        request=request,
        metadata=RawDocumentMetadata(
            url=str(request.url),
            final_url=str(request.url),
            fetch_mode=FetchMode.HTTP,
            elapsed_ms=elapsed_ms,
            error_type=error_type,
        ),
        success=False,
        error_message=message,
    )

# 现在对status完全可控，不用再怕Crawlee包装成SessionError了
def _classify_status_code(status_code: int) -> FetchErrorType | None:
    if 200 <= status_code < 400:
        return None
    if status_code == 404:
        return FetchErrorType.NOT_FOUND
    if status_code == 403:
        return FetchErrorType.FORBIDDEN
    if status_code == 429:
        return FetchErrorType.RATE_LIMITED
    if status_code >= 500:
        return FetchErrorType.SERVER_ERROR
    return FetchErrorType.UNKNOWN


def _is_html_content(content_type: str) -> bool:
    return "text/html" in content_type.lower()
