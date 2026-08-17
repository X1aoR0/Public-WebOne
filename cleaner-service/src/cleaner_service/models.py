"""Cleaner-service data structures."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, Field

# Minimal projection from crawl_results; avoid coupling this service to Fetcher's full model.
class CrawlResultRef(BaseModel):
    url: str
    final_url: str | None = None
    url_hash: str | None = None
    domain: str | None = None
    status_code: int | None = None
    content_type: str | None = None
    body_path: str | None = None
    body_sha256: str | None = None
    body_bytes: int | None = None
    fetched_at: datetime | None = None
    raw: dict[str, Any] = Field(default_factory=dict)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "CrawlResultRef":
        metadata = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
        storage = payload.get("storage") if isinstance(payload.get("storage"), dict) else {}
        url = str(payload.get("url") or metadata.get("url") or payload.get("final_url") or metadata.get("final_url") or "")
        return cls(
            url=url,
            final_url=_optional_str(payload.get("final_url") or metadata.get("final_url")),
            url_hash=_optional_str(payload.get("url_hash") or metadata.get("url_hash")),
            domain=_optional_str(payload.get("domain") or metadata.get("domain")) or domain_from_url(url),
            status_code=_optional_int(payload.get("status_code") or metadata.get("status_code")),
            content_type=_optional_str(payload.get("content_type") or metadata.get("content_type")),
            body_path=_optional_str(payload.get("body_path") or storage.get("body_path")),
            body_sha256=_optional_str(payload.get("body_sha256") or metadata.get("body_sha256")),
            body_bytes=_optional_int(payload.get("body_bytes") or metadata.get("body_bytes")),
            fetched_at=_optional_datetime(payload.get("fetched_at") or metadata.get("fetched_at")),
            raw=payload,
        )


class LlmPreparedInput(BaseModel):
    url: str
    url_hash: str
    final_url: str | None = None
    domain: str | None = None
    title_hint: str = ""
    prepared_text: str
    body_sha256: str | None = None
    body_path: str | None = None
    fetched_at: datetime | None = None
    prepared_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    preparer: str = "cleaner-service-llm-input-v1"


class LlmReview(BaseModel):
    url: str
    url_hash: str
    final_url: str | None = None
    domain: str | None = None
    title_hint: str = ""
    prepared_text: str
    body_sha256: str | None = None
    body_path: str | None = None
    fetched_at: datetime | None = None
    prompt_version: str
    model: str
    decision: Literal["accept", "reject"]
    page_type: str
    score: int
    confidence: float
    training_text: str | None = None
    reason: str
    sample_rate: int = 1
    reviewed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class TrainingText(BaseModel):
    doc_id: str
    url: str
    domain: str | None = None
    title: str = ""
    language: str = "unknown"
    page_type: str
    text: str
    source: dict[str, Any]
    quality: dict[str, Any]


class DatasetPaths(BaseModel):
    llm_review: str


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _optional_datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def domain_from_url(url: str) -> str | None:
    host = urlparse(url).hostname
    return host.lower() if host else None
