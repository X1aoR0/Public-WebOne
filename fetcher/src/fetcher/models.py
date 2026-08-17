"""WebOne Fetcher 的跨模块数据结构。"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, NonNegativeFloat, NonNegativeInt


class FetchMode(StrEnum):
    """Fetcher 支持的抓取模式。"""

    HTTP = "http"
    RENDER = "render"


class FetchErrorType(StrEnum):
    """Fetcher 对外暴露的稳定错误类型。"""

    TIMEOUT = "timeout"
    # 404
    NOT_FOUND = "not_found"
    # 403
    FORBIDDEN = "forbidden"
    # 429
    RATE_LIMITED = "rate_limited"
    # 5xx
    SERVER_ERROR = "server_error"
    # 网络层错误
    NETWORK_ERROR = "network_error"
    # URL 本身不合法
    INVALID_URL = "invalid_url"
    UNKNOWN = "unknown"


class CrawlRequest(BaseModel):
    """WebOne 发给 backend 的统一抓取请求。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)
    # 由于是HttpUrl类型，因此会被Pydantic Check
    url: HttpUrl
    method: str = Field(default="GET", min_length=1)
    # 
    headers: dict[str, str] = Field(default_factory=dict)
    mode: FetchMode = FetchMode.HTTP
    max_retries: NonNegativeInt = 2
    timeout_seconds: NonNegativeFloat = 10.0
    wait_selector: str | None = None

# 抓取后的落盘数据，Example：
#   {
#     "url": "http://localhost:8080/static/page/1",
#     "url_hash": "0d08...",
#     "final_url": "http://localhost:8080/static/page/1",
#     "fetch_mode": "http",
#     "status_code": 200,
#     "content_type": "text/html; charset=utf-8",
#     "elapsed_ms": 31,
#     "body_path": "data/raw/crawl/date=2026-07-28/hour=12/html/page.html",
#     "body_sha256": "abc123",
#     "body_bytes": 128,
#     "links": [
#       "http://localhost:8080/static/page/2"
#     ],
#     "error_type": null,
#     "fetched_at": "2026-07-28T12:00:00Z"
#   }
class RawDocumentMetadata(BaseModel):
    """Raw Storage 可直接落盘的页面抓取元数据。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    url: HttpUrl
    # Frontier 生成的标准化 URL hash；RawStorage 会在缺失时按 url 兜底补齐。
    url_hash: str | None = None
    final_url: HttpUrl
    fetch_mode: FetchMode
    status_code: int | None = None
    content_type: str = ""
    elapsed_ms: NonNegativeInt
    body_path: str | None = None
    body_sha256: str | None = None
    body_bytes: NonNegativeInt = 0
    links: list[str] = Field(default_factory=list)
    error_type: FetchErrorType | None = None
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

# 返回给Fetcher Core的统一抓取结果
class CrawlResult(BaseModel):
    """backend 返回给 Fetcher Core 的统一抓取结果。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    request: CrawlRequest
    metadata: RawDocumentMetadata | None = None
    # body 是 Core 写 RawStorage 时使用的运行时内容，不进入 JSON/dict 序列化。
    body: bytes | None = Field(default=None, exclude=True, repr=False)
    success: bool
    error_message: str | None = None
