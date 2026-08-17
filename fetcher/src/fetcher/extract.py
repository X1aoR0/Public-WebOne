"""HTML 链接抽取与规范化。"""

from __future__ import annotations

from html.parser import HTMLParser
from urllib.parse import urldefrag, urljoin, urlparse

_STATIC_RESOURCE_EXTENSIONS = {
    ".7z",
    ".aac",
    ".avi",
    ".avif",
    ".bmp",
    ".br",
    ".bz2",
    ".css",
    ".csv",
    ".doc",
    ".docx",
    ".eot",
    ".flac",
    ".gif",
    ".gz",
    ".ico",
    ".jpeg",
    ".jpg",
    ".js",
    ".json",
    ".m4a",
    ".m4v",
    ".mov",
    ".mp3",
    ".mp4",
    ".ogg",
    ".otf",
    ".pdf",
    ".png",
    ".ppt",
    ".pptx",
    ".rar",
    ".svg",
    ".tar",
    ".tgz",
    ".ttf",
    ".wav",
    ".webm",
    ".webp",
    ".woff",
    ".woff2",
    ".xls",
    ".xlsx",
    ".xml",
    ".zip",
}


def extract_links(html: str, base_url: str) -> list[str]:
    """从 HTML 中抽取可继续抓取的稳定链接。"""

    parser = _LinkParser()
    parser.feed(html)

    seen: set[str] = set()
    links: list[str] = []
    for raw_link in parser.links:
        normalized = normalize_link(raw_link, base_url)
        if normalized is None or normalized in seen:
            continue
        seen.add(normalized)
        links.append(normalized)
    return links


def normalize_link(raw_link: str, base_url: str) -> str | None:
    """把页面里的原始链接转换成绝对 URL，并过滤不可抓取链接。"""

    link = raw_link.strip()
    if not link or link.startswith("#"):
        return None

    scheme = urlparse(link).scheme.lower()
    if scheme in {"javascript", "mailto", "tel", "data"}:
        return None

    absolute = urljoin(base_url, link)
    without_fragment, _fragment = urldefrag(absolute)
    parsed = urlparse(without_fragment)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return None
    if _looks_like_static_resource(parsed.path):
        return None
    return without_fragment


def _looks_like_static_resource(path: str) -> bool:
    """按路径后缀过滤不应进入 Frontier 的静态资源。"""

    lower_path = path.lower()
    last_segment = lower_path.rsplit("/", 1)[-1]
    if "." not in last_segment:
        return False
    suffix = "." + last_segment.rsplit(".", 1)[-1]
    return suffix in _STATIC_RESOURCE_EXTENSIONS


class _LinkParser(HTMLParser):
    """只收集后续抓取需要的文档链接。"""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = {key.lower(): value for key, value in attrs if value is not None}
        match tag.lower():
            case "a":
                self._append(attr_map.get("href"))
            case "link":
                rel = {item.strip().lower() for item in (attr_map.get("rel") or "").split()}
                if rel & {"canonical", "alternate"}:
                    self._append(attr_map.get("href"))

    def _append(self, value: str | None) -> None:
        if value is not None:
            self.links.append(value)
