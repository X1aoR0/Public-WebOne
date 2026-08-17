from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from fetcher.minio_storage import MinIOMetadataBatchWriter, MinIORawStorage, MinIORawStorageConfig
from fetcher.models import CrawlRequest, CrawlResult, FetchMode, RawDocumentMetadata


def test_minio_raw_storage_writes_body_and_metadata_objects() -> None:
    client = _FakeMinioClient()
    storage = MinIORawStorage(
        MinIORawStorageConfig(
            endpoint="localhost:9000",
            access_key="webone",
            secret_key="test-secret",
            bucket="webone",
            root_prefix="raw",
        ),
        client=client,
    )
    metadata = _metadata()
    body = b"<!doctype html><title>ok</title>"

    stored = storage.write(metadata, body)

    body_key = "raw/crawl/date=2026-07-29/hour=15/html/frontier-hash.html"
    metadata_key = "raw/crawl/date=2026-07-29/hour=15/meta/frontier-hash.metadata.json"
    assert client.created_buckets == ["webone"]
    assert stored.body_path == f"s3a://webone/{body_key}"
    assert stored.metadata_path == f"s3a://webone/{metadata_key}"
    assert client.objects[("webone", body_key)] == body
    encoded_metadata = client.objects[("webone", metadata_key)]
    decoded_metadata = json.loads(encoded_metadata.decode("utf-8"))
    assert decoded_metadata["url_hash"] == "frontier-hash"
    assert decoded_metadata["body_path"] == stored.body_path
    assert decoded_metadata["body_sha256"]
    assert decoded_metadata["body_bytes"] == len(body)
    assert stored.metadata.body_path == stored.body_path


def test_minio_raw_storage_backfills_url_hash_when_missing() -> None:
    client = _FakeMinioClient(existing_buckets={"webone"})
    storage = MinIORawStorage(MinIORawStorageConfig(bucket="webone"), client=client)
    metadata = _metadata(url_hash=None)

    stored = storage.write(metadata, b"body")

    assert client.created_buckets == []
    assert stored.metadata.url_hash is not None
    assert stored.metadata_path.endswith(f"/meta/{stored.metadata.url_hash}.metadata.json")


def test_minio_raw_storage_rejects_result_without_metadata() -> None:
    storage = MinIORawStorage(MinIORawStorageConfig(), client=_FakeMinioClient())
    request = CrawlRequest(url="http://localhost:8080/static/page/1")
    result = CrawlResult(request=request, success=False)

    with pytest.raises(ValueError, match="crawl result must include metadata"):
        storage.write_result(result)


def test_minio_metadata_batch_writer_writes_jsonl_part_by_partition() -> None:
    client = _FakeMinioClient()
    writer = MinIOMetadataBatchWriter(MinIORawStorageConfig(bucket="webone"), client=client)
    first = _metadata(url_hash="page-1")
    second = _metadata(url_hash="page-2")

    written = writer.write_batch([first, second], batch_id="batch-a")

    metadata_key = "raw/crawl/date=2026-07-29/hour=15/meta/part-batch-a.jsonl"
    assert written[0].metadata_path == f"s3a://webone/{metadata_key}"
    assert written[0].record_count == 2
    assert client.content_types[("webone", metadata_key)] == "application/x-ndjson"
    lines = client.objects[("webone", metadata_key)].decode("utf-8").splitlines()
    decoded = [json.loads(line) for line in lines]
    assert [row["url_hash"] for row in decoded] == ["page-1", "page-2"]
    assert decoded[0]["fetched_at"] == "2026-07-29T15:30:00Z"


def test_minio_metadata_batch_writer_groups_different_hours() -> None:
    client = _FakeMinioClient(existing_buckets={"webone"})
    writer = MinIOMetadataBatchWriter(MinIORawStorageConfig(bucket="webone"), client=client)
    first = _metadata(url_hash=None)
    second = _metadata(
        url_hash="hour-16",
        fetched_at=datetime(2026, 7, 29, 16, 1, tzinfo=timezone.utc),
    )

    written = writer.write_batch([first, second], batch_id="batch-b")

    assert client.created_buckets == []
    assert [item.record_count for item in written] == [1, 1]
    assert {
        item.metadata_path for item in written
    } == {
        "s3a://webone/raw/crawl/date=2026-07-29/hour=15/meta/part-batch-b.jsonl",
        "s3a://webone/raw/crawl/date=2026-07-29/hour=16/meta/part-batch-b.jsonl",
    }
    hour_15_key = "raw/crawl/date=2026-07-29/hour=15/meta/part-batch-b.jsonl"
    hour_15_row = json.loads(client.objects[("webone", hour_15_key)].decode("utf-8"))
    assert hour_15_row["url_hash"]


def test_minio_metadata_batch_writer_ignores_empty_batch() -> None:
    client = _FakeMinioClient()
    writer = MinIOMetadataBatchWriter(MinIORawStorageConfig(bucket="webone"), client=client)

    assert writer.write_batch([]) == []
    assert client.objects == {}


def _metadata(
    url_hash: str | None = "frontier-hash",
    fetched_at: datetime | None = None,
) -> RawDocumentMetadata:
    return RawDocumentMetadata(
        url="http://localhost:8080/static/page/1",
        url_hash=url_hash,
        final_url="http://localhost:8080/static/page/1",
        fetch_mode=FetchMode.HTTP,
        status_code=200,
        content_type="text/html; charset=utf-8",
        elapsed_ms=31,
        fetched_at=fetched_at or datetime(2026, 7, 29, 15, 30, tzinfo=timezone.utc),
    )


class _FakeMinioClient:
    def __init__(self, existing_buckets: set[str] | None = None) -> None:
        self.existing_buckets = set(existing_buckets or set())
        self.created_buckets: list[str] = []
        self.objects: dict[tuple[str, str], bytes] = {}
        self.content_types: dict[tuple[str, str], str] = {}

    def bucket_exists(self, bucket_name: str) -> bool:
        return bucket_name in self.existing_buckets

    def make_bucket(self, bucket_name: str) -> None:
        self.existing_buckets.add(bucket_name)
        self.created_buckets.append(bucket_name)

    def put_object(
        self,
        bucket_name: str,
        object_name: str,
        data,
        length: int,
        content_type: str = "application/octet-stream",
    ) -> None:
        payload = data.read(length)
        self.objects[(bucket_name, object_name)] = payload
        self.content_types[(bucket_name, object_name)] = content_type
