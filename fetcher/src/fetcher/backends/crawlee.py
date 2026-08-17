"""基于 Crawlee Python 的 Fetcher backend。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from hashlib import sha256
import re

from fetcher.extract import extract_links
from fetcher.models import (
    CrawlRequest,
    CrawlResult,
    FetchErrorType,
    FetchMode,
    RawDocumentMetadata,
)
from fetcher.request.signing import SignerRegistry


@dataclass(frozen=True)
class CrawleeBackend:
    """使用 Crawlee 的 HttpCrawler 执行普通 HTTP 抓取。"""

    name: str = "crawlee"
    signer_registry: SignerRegistry = field(default_factory=SignerRegistry)

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        """抓取单个 URL，并把 Crawlee 结果转换成 WebOne CrawlResult。"""

        # 延迟导入 Crawlee，避免只使用 registry/model 时就强制加载重运行时。
        from crawlee import Request
        from crawlee.crawlers import HttpCrawler, HttpCrawlingContext
        prepared_request = self.signer_registry.prepare(request)
        # 这就是Crawlee的Api了
        crawler = HttpCrawler(max_request_retries=prepared_request.max_retries)
        # 开始时间
        started_at = time.perf_counter()
        result: CrawlResult | None = None

        @crawler.router.default_handler
        async def request_handler(context: HttpCrawlingContext) -> None:
            nonlocal result

            # default_handler 只处理 Crawlee 认为成功的响应；这里把框架响应对象
            # 立即收敛成 WebOne 的 RawDocumentMetadata，避免后续模块依赖 Crawlee。
            # 这里取response body，耗时，状态码，Content-Type，最终URL，错误类型
            body = await context.http_response.read()
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            status_code = context.http_response.status_code
            content_type = _header_value(context.http_response.headers, "content-type")
            final_url = context.request.loaded_url or context.request.url
            error_type = _classify_status_code(status_code)
            links = (
                extract_links(body.decode("utf-8", errors="replace"), final_url)
                if _is_html_content(content_type)
                else []
            )
            # 转成 Webone的metadata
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
            # WebOne的统一Result，body 只作为 Core 写 RawStorage 的运行时内容。
            result = CrawlResult(
                request=request,
                metadata=metadata,
                body=body,
                success=error_type is None,
                error_message=None if error_type is None else f"HTTP {status_code}",
            )
        
        # 失败请求路径会走这里，Crawlee 默认会把 404 这类响应当失败处理，不进入 default_handler
        @crawler.failed_request_handler
        async def failed_request_handler(context: HttpCrawlingContext, exc: Exception) -> None:
            nonlocal result

            # Crawlee 默认会把 4xx/5xx 这类状态码作为失败请求处理，handler 不会进入
            # default_handler。这里把失败请求同样转换成 WebOne 的 CrawlResult。
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            # 映射错误码

            status_code = _exception_status_code(exc)
            error_type = (
                _classify_status_code(status_code)
                if status_code is not None
                else FetchErrorType.NETWORK_ERROR
            )
            result = CrawlResult(
                request=request,
                metadata=RawDocumentMetadata(
                    url=str(request.url),
                    final_url=context.request.loaded_url or context.request.url,
                    fetch_mode=FetchMode.HTTP,
                    status_code=status_code,
                    elapsed_ms=elapsed_ms,
                    error_type=error_type,
                ),
                success=False,
                error_message=f"HTTP {status_code}" if status_code is not None else str(exc),
            )

        try:
            # 真正的执行，crawler 支持批量 Request；这里使用显式 Request 才能传递 headers。
            await crawler.run(
                [
                    Request(
                        uniqueKey=str(prepared_request.url),
                        url=str(prepared_request.url),
                        method=prepared_request.method,
                        headers=prepared_request.headers,
                    )
                ]
            )
        except Exception as exc:  # noqa: BLE001 - backend 边界需要把框架异常收敛为 CrawlResult。
            # 框架级异常兜底
            # 这里处理的是 Crawlee 没有交给 failed_request_handler 的框架级异常，
            # 比如网络初始化、运行时状态或其他非 HTTP 响应错误。
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            # 提取异常链中的错误码
            status_code = _exception_status_code(exc)
            error_type = (
                _classify_status_code(status_code)
                if status_code is not None
                else FetchErrorType.NETWORK_ERROR
            )
            metadata = RawDocumentMetadata(
                url=str(request.url),
                final_url=str(request.url),
                fetch_mode=FetchMode.HTTP,
                status_code=status_code,
                elapsed_ms=elapsed_ms,
                error_type=error_type,
            )
            return CrawlResult(
                request=request,
                metadata=metadata,
                success=False,
                error_message=f"HTTP {status_code}" if status_code is not None else str(exc),
            )
        # result为空的兜底
        if result is None:
            # 理论上 run 结束后应由 default_handler 或 failed_request_handler 写入 result。
            # 保留兜底分支，避免 backend 在异常框架状态下返回 None。
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            metadata = RawDocumentMetadata(
                url=str(request.url),
                final_url=str(request.url),
                fetch_mode=FetchMode.HTTP,
                elapsed_ms=elapsed_ms,
                error_type=FetchErrorType.UNKNOWN,
            )
            return CrawlResult(
                request=request,
                metadata=metadata,
                success=False,
                error_message="crawlee finished without a response",
            )

        return result


def _classify_status_code(status_code: int) -> FetchErrorType | None:
    """把 HTTP 状态码映射为 WebOne 对外稳定的错误类型。"""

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

# Crawlee对429有特殊处理，429会被视为session blocked，抛出SessionError
# 所以异常对象里没有status_code属性，只有错误文本里有HTTP status code 429
def _exception_status_code(exc: Exception) -> int | None:
    """从 Crawlee 包装过的异常链里提取 HTTP 状态码。"""

    current: BaseException | None = exc
    while current is not None:
        status_code = getattr(current, "status_code", None)
        if isinstance(status_code, int):
            return status_code
        match = re.search(r"HTTP status code (\d{3})", str(current))
        if match is not None:
            return int(match.group(1))
        current = current.__cause__ or current.__context__
    return None


# 兼容content-type 和Content-Type
def _header_value(headers: object, key: str) -> str:
    """兼容不同 header 容器，按常见大小写形式读取 header 值。"""

    if hasattr(headers, "get"):
        value = headers.get(key) or headers.get(key.title())
        if value is not None:
            return str(value)
    return ""


def _is_html_content(content_type: str) -> bool:
    return "text/html" in content_type.lower()
