"""Prepare visible page text for LLM extraction and review."""

from __future__ import annotations

from html.parser import HTMLParser
import re

from cleaner_service.models import CrawlResultRef, LlmPreparedInput
from cleaner_service.paths import hash_url


def prepare_llm_input(result: CrawlResultRef, html: bytes) -> LlmPreparedInput:
    raw_html = html.decode("utf-8", errors="replace")
    visible = VisibleTextHTMLParser()
    visible.feed(raw_html)
    prepared_text = build_prepared_text(result, visible)
    return LlmPreparedInput(
        url=result.url,
        url_hash=result.url_hash or hash_url(result.url),
        final_url=result.final_url,
        domain=result.domain,
        title_hint=visible.title,
        prepared_text=prepared_text,
        body_sha256=result.body_sha256,
        body_path=result.body_path,
        fetched_at=result.fetched_at,
    )


def build_prepared_text(result: CrawlResultRef, visible: "VisibleTextHTMLParser") -> str:
    parts = [
        f"URL: {result.url}",
        f"DOMAIN: {result.domain or ''}",
        f"TITLE: {visible.title}",
        "VISIBLE_TEXT:",
    ]
    parts.extend(visible.blocks if visible.blocks else [visible.all_text])
    return "\n".join(part for part in parts if part is not None).strip()


def normalize_text(value: str) -> str:
    return re.sub(r"\s+", " ", value).strip()


class VisibleTextHTMLParser(HTMLParser):
    block_tags = {"h1", "h2", "h3", "h4", "h5", "h6", "p", "li", "blockquote", "pre", "figcaption", "dt", "dd"}
    ignored_tags = {"script", "style", "noscript", "template", "svg", "canvas", "iframe"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.title = ""
        self.blocks: list[str] = []
        self._all_text_parts: list[str] = []
        self._ignored_depth = 0
        self._capture_title = False
        self._current_block: list[str] | None = None
        self._hidden_depth = 0

    @property
    def all_text(self) -> str:
        return "\n".join(self._all_text_parts)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attrs_map = {key.lower(): value or "" for key, value in attrs}
        if tag in self.ignored_tags:
            self._ignored_depth += 1
            return
        if self._ignored_depth > 0:
            return
        if is_hidden(attrs_map):
            self._hidden_depth += 1
            return
        if self._hidden_depth > 0:
            return
        if tag == "title":
            self._capture_title = True
        if tag in self.block_tags:
            self._current_block = []

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in self.ignored_tags and self._ignored_depth > 0:
            self._ignored_depth -= 1
            return
        if self._ignored_depth > 0:
            return
        if self._hidden_depth > 0:
            self._hidden_depth -= 1
            return
        if tag == "title":
            self._capture_title = False
        if tag in self.block_tags and self._current_block is not None:
            text = normalize_text(" ".join(self._current_block))
            if text and (not self.blocks or text != self.blocks[-1]):
                self.blocks.append(text)
            self._current_block = None

    def handle_data(self, data: str) -> None:
        if self._ignored_depth > 0 or self._hidden_depth > 0:
            return
        text = normalize_text(data)
        if not text:
            return
        if self._capture_title:
            self.title = normalize_text(f"{self.title} {text}")
        if self._current_block is not None:
            self._current_block.append(text)
        self._all_text_parts.append(text)


def is_hidden(attrs: dict[str, str]) -> bool:
    if "hidden" in attrs:
        return True
    if attrs.get("aria-hidden", "").lower() == "true":
        return True
    style = attrs.get("style", "")
    return bool(re.search(r"(display\s*:\s*none|visibility\s*:\s*hidden)", style, flags=re.IGNORECASE))
