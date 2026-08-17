from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path

import pytest

from fetcher.models import CrawlRequest, CrawlResult, FetchErrorType, FetchMode, RawDocumentMetadata
from fetcher.storage import RawStorage, url_hash


def test_raw_storage_writes_html_body_and_metadata(tmp_path: Path) -> None:
    body = b"<!doctype html><title>ok</title>"
    metadata = _metadata(
        content_type="text/html; charset=utf-8",
        links=["http://localhost:8080/static/page/2"],
    )

    stored = RawStorage(tmp_path).write(metadata, body)

    expected_hash = "frontier-url-hash"
    expected_partition = tmp_path / "crawl" / "date=2026-07-28" / "hour=12"
    assert stored.body_path == expected_partition / "html" / f"{expected_hash}.html"
    assert stored.metadata_path == expected_partition / "meta" / f"{expected_hash}.metadata.json"
    assert stored.body_path.read_bytes() == body
    assert stored.metadata.url_hash == expected_hash
    assert stored.metadata.body_path == str(stored.body_path)
    assert stored.metadata.body_sha256 == sha256(body).hexdigest()
    assert stored.metadata.body_bytes == len(body)
    assert stored.metadata.links == ["http://localhost:8080/static/page/2"]

    loaded = RawStorage(tmp_path).read_metadata(stored.metadata_path)
    assert loaded == stored.metadata


def test_raw_storage_writes_crawl_result(tmp_path: Path) -> None:
    body = b"result body"
    metadata = _metadata(content_type="text/html")
    request = CrawlRequest(url=metadata.url)
    result = CrawlResult(request=request, metadata=metadata, body=body, success=True)

    stored = RawStorage(tmp_path).write_result(result)

    assert stored.body_path is not None
    assert stored.body_path.read_bytes() == body
    assert stored.metadata.body_bytes == len(body)


def test_raw_storage_backfills_url_hash_when_missing(tmp_path: Path) -> None:
    metadata = _metadata(content_type="text/html", url_hash=None)

    stored = RawStorage(tmp_path).write(metadata, b"body")

    expected_hash = url_hash(str(metadata.url))
    assert stored.metadata.url_hash == expected_hash
    assert stored.metadata_path.name == f"{expected_hash}.metadata.json"
    assert stored.body_path is not None
    assert stored.body_path.name == f"{expected_hash}.html"


def test_raw_storage_rejects_result_without_metadata(tmp_path: Path) -> None:
    request = CrawlRequest(url="http://localhost:8080/static/page/1")
    result = CrawlResult(request=request, success=False)

    with pytest.raises(ValueError, match="crawl result must include metadata"):
        RawStorage(tmp_path).write_result(result)


def test_raw_storage_writes_json_body_to_json_directory(tmp_path: Path) -> None:
    body = b'{"ok": true}'
    metadata = _metadata(content_type="application/json")

    stored = RawStorage(tmp_path).write(metadata, body)

    assert stored.body_path is not None
    assert stored.body_path.parent.name == "json"
    assert stored.body_path.suffix == ".json"
    assert stored.body_path.read_bytes() == body


def test_raw_storage_writes_unknown_body_to_binary_directory(tmp_path: Path) -> None:
    body = b"\x00\x01"
    metadata = _metadata(content_type="image/jpeg")

    stored = RawStorage(tmp_path).write(metadata, body)

    assert stored.body_path is not None
    assert stored.body_path.parent.name == "binary"
    assert stored.body_path.suffix == ".bin"
    assert stored.body_path.read_bytes() == body


def test_raw_storage_writes_metadata_without_body(tmp_path: Path) -> None:
    metadata = _metadata(
        content_type="",
        status_code=404,
        error_type=FetchErrorType.NOT_FOUND,
    )

    stored = RawStorage(tmp_path).write(metadata, None)

    assert stored.body_path is None
    assert stored.metadata.body_path is None
    assert stored.metadata.body_sha256 is None
    assert stored.metadata.body_bytes == 0
    assert stored.metadata.error_type == "not_found"
    assert stored.metadata_path.exists()


def test_url_hash_is_stable() -> None:
    url = "http://localhost:8080/static/page/1"

    assert url_hash(url) == url_hash(url)
    assert url_hash(url) == sha256(url.encode("utf-8")).hexdigest()


def _metadata(
    *,
    content_type: str,
    status_code: int | None = 200,
    links: list[str] | None = None,
    error_type: FetchErrorType | None = None,
    url_hash: str | None = "frontier-url-hash",
) -> RawDocumentMetadata:
    return RawDocumentMetadata(
        url="http://localhost:8080/static/page/1",
        url_hash=url_hash,
        final_url="http://localhost:8080/static/page/1",
        fetch_mode=FetchMode.HTTP,
        status_code=status_code,
        content_type=content_type,
        elapsed_ms=31,
        links=links or [],
        error_type=error_type,
        fetched_at=datetime(2026, 7, 28, 12, 0, tzinfo=timezone.utc),
    )
