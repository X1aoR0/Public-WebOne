from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from fetcher.models import (
    CrawlRequest,
    CrawlResult,
    FetchErrorType,
    FetchMode,
    RawDocumentMetadata,
)


def test_crawl_request_defaults_to_http_mode() -> None:
    request = CrawlRequest(url="http://localhost:8080/static/page/1")

    assert str(request.url) == "http://localhost:8080/static/page/1"
    assert request.method == "GET"
    assert request.headers == {}
    assert request.mode == "http"
    assert request.max_retries == 2
    assert request.timeout_seconds == 10.0
    assert request.wait_selector is None


def test_crawl_request_headers_are_not_shared() -> None:
    first = CrawlRequest(url="http://localhost:8080/static/page/1")
    second = CrawlRequest(url="http://localhost:8080/static/page/2")

    first.headers["User-Agent"] = "webone-test"

    assert second.headers == {}


def test_crawl_request_rejects_invalid_url() -> None:
    with pytest.raises(ValidationError):
        CrawlRequest(url="not-a-url")


def test_raw_document_metadata_serializes_to_json_ready_values() -> None:
    fetched_at = datetime(2026, 7, 28, 12, 0, tzinfo=timezone.utc)
    metadata = RawDocumentMetadata(
        url="http://localhost:8080/static/page/1",
        url_hash="url-hash-1",
        final_url="http://localhost:8080/static/page/1",
        fetch_mode=FetchMode.HTTP,
        status_code=200,
        content_type="text/html; charset=utf-8",
        elapsed_ms=31,
        body_path="data/raw/crawl/date=2026-07-28/hour=12/html/page.html",
        body_sha256="abc123",
        body_bytes=128,
        links=["http://localhost:8080/static/page/2"],
        error_type=None,
        fetched_at=fetched_at,
    )

    dumped = metadata.model_dump(mode="json")

    assert dumped == {
        "url": "http://localhost:8080/static/page/1",
        "url_hash": "url-hash-1",
        "final_url": "http://localhost:8080/static/page/1",
        "fetch_mode": "http",
        "status_code": 200,
        "content_type": "text/html; charset=utf-8",
        "elapsed_ms": 31,
        "body_path": "data/raw/crawl/date=2026-07-28/hour=12/html/page.html",
        "body_sha256": "abc123",
        "body_bytes": 128,
        "links": ["http://localhost:8080/static/page/2"],
        "error_type": None,
        "fetched_at": "2026-07-28T12:00:00Z",
    }


def test_raw_document_metadata_serializes_error_type() -> None:
    metadata = RawDocumentMetadata(
        url="http://localhost:8080/missing",
        url_hash="missing-hash",
        final_url="http://localhost:8080/missing",
        fetch_mode=FetchMode.HTTP,
        status_code=404,
        elapsed_ms=12,
        error_type=FetchErrorType.NOT_FOUND,
    )

    assert metadata.model_dump(mode="json")["error_type"] == "not_found"


def test_crawl_result_links_request_and_metadata() -> None:
    request = CrawlRequest(url="http://localhost:8080/static/page/1")
    metadata = RawDocumentMetadata(
        url=request.url,
        url_hash="request-hash",
        final_url=request.url,
        fetch_mode=FetchMode.HTTP,
        status_code=200,
        elapsed_ms=10,
    )

    result = CrawlResult(request=request, metadata=metadata, success=True)

    assert result.success is True
    assert result.error_message is None
    assert result.model_dump(mode="json")["metadata"]["status_code"] == 200


def test_crawl_result_carries_body_without_serializing_it() -> None:
    request = CrawlRequest(url="http://localhost:8080/static/page/1")
    result = CrawlResult(request=request, body=b"raw body", success=True)

    assert result.body == b"raw body"
    assert "body" not in result.model_dump(mode="json")
