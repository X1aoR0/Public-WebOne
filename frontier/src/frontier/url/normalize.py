"""URL 去重和调度前使用的规范化工具。"""

from __future__ import annotations

import hashlib
import string
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

from frontier.models import NormalizeResult

SUPPORTED_SCHEMES = frozenset({"http", "https"})
UNRESERVED_CHARS = frozenset(string.ascii_letters + string.digits + "-._~")
TRACKING_QUERY_PARAMS = frozenset(
    {
        "_ga",
        "_gl",
        "fbclid",
        "gclid",
        "utm_campaign",
        "utm_content",
        "utm_medium",
        "utm_source",
        "utm_term",
        "yclid",
    }
)

def normalize_url(raw_url: str) -> NormalizeResult:
    """把原始 URL 规范化成适合比较和计算 hash 的稳定形式。"""
    original_url = raw_url
    raw_url = raw_url.strip()
    if not raw_url:
        return _reject(original_url, "empty_url")

    try:
        # urlsplit 不会做网络请求，只负责把 URL 拆成 scheme/netloc/path/query/fragment。
        parsed = urlsplit(raw_url)
    except ValueError:
        return _reject(original_url, "invalid_url")
    scheme = parsed.scheme.lower()
    if scheme not in SUPPORTED_SCHEMES:
        return _reject(original_url, "unsupported_scheme")

    if not parsed.hostname:
        return _reject(original_url, "missing_host")
    try:
        netloc = _normalize_netloc(parsed.hostname, parsed.port, scheme)
    except ValueError:
        return _reject(original_url, "invalid_url")
    
    path = _normalize_path(parsed.path)

    query, removed = _normalize_query(parsed.query)
    # fragment 不参与内容定位，统一丢弃，避免同一页面的锚点被重复调度。
    normalized_url = urlunsplit((scheme, netloc, path, query, ""))

    return NormalizeResult(
        original_url=original_url,
        normalized_url=normalized_url,
        url_hash=url_hash(normalized_url),
        rejected=False,
        reject_reason=None,
        removed_query_params=removed,
    )


def url_hash(normalized_url: str) -> str:
    """返回 normalized URL 的稳定 SHA-256 十六进制摘要。"""
    return hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()


def _reject(original_url: str, reason: str) -> NormalizeResult:
    return NormalizeResult(
        original_url=original_url,
        normalized_url=None,
        url_hash=None,
        rejected=True,
        reject_reason=reason,
        removed_query_params=[],
    )

def _normalize_netloc(hostname: str, port: int | None, scheme: str) -> str:
    host = hostname.lower()
    # IPv6 host 在 URL netloc 中需要保留方括号，例如 [::1]:8080。
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"

    if port is None:
        return host
    # 默认端口不影响资源定位，删除后能减少同义 URL。
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        return host
    return f"{host}:{port}"


def _normalize_path(path: str) -> str:
    if not path:
        return "/"

    return _normalize_percent_encoded_path(path)


def _normalize_percent_encoded_path(path: str) -> str:
    normalized: list[str] = []
    index = 0
    while index < len(path):
        char = path[index]
        if char == "%" and index + 2 < len(path):
            hex_value = path[index + 1:index + 3]
            try:
                value = int(hex_value, 16)
            except ValueError:
                normalized.append("%25")
                index += 1
                continue
            decoded = chr(value)
            if decoded in UNRESERVED_CHARS:
                normalized.append(decoded)
            else:
                normalized.append(f"%{hex_value.upper()}")
            index += 3
            continue
        normalized.append(char)
        index += 1
    return quote("".join(normalized), safe="/:@!$&'()*+,;=-._~%")


def _normalize_query(query: str) -> tuple[str, list[str]]:
    if not query:
        return "", []

    kept: list[tuple[str, str]] = []
    removed: list[str] = []
    for key, value in parse_qsl(query, keep_blank_values=True):
        # 追踪参数通常不影响正文内容，去掉后能降低重复抓取。
        if key.lower() in TRACKING_QUERY_PARAMS:
            removed.append(key)
            continue
        kept.append((key, value))

    # query 排序保证 a=1&b=2 和 b=2&a=1 产出同一个 normalized URL。
    kept.sort(key=lambda item: (item[0], item[1]))
    return urlencode(kept, doseq=True), removed
