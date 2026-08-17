"""MinIO-backed Raw Storage for WebOne crawl outputs."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass
from datetime import timezone
from hashlib import sha256
from uuid import uuid4
from typing import Protocol

from minio import Minio

from fetcher.models import CrawlResult, RawDocumentMetadata
from fetcher.storage import _body_subdir, _body_suffix, url_hash


@dataclass(frozen=True)
class MinIORawStorageConfig:
    """Connection and layout settings for MinIO raw storage."""

    endpoint: str = "localhost:9000"
    access_key: str = "webone"
    secret_key: str = ""
    bucket: str = "webone"
    secure: bool = False
    root_prefix: str = "raw"


@dataclass(frozen=True)
class StoredObjectDocument:
    """A Raw Storage write result using object keys instead of local paths."""

    body_path: str | None
    metadata_path: str
    metadata: RawDocumentMetadata


# batch writer的返回值
@dataclass(frozen=True)
class StoredMetadataBatch:
    """A batch metadata landing object written as JSONL."""
    # 写到 MinIO 的 JSONL part 文件 URI
    metadata_path: str
    # 这个 part 文件里有多少条 metadata
    record_count: int

# 对象存储Client抽象
class ObjectStorageClient(Protocol):
    """Small subset of MinIO client methods used by MinIORawStorage."""

    def bucket_exists(self, bucket_name: str) -> bool: ...

    def make_bucket(self, bucket_name: str) -> None: ...

    def put_object(
        self,
        bucket_name: str,
        object_name: str,
        data,
        length: int,
        content_type: str = "application/octet-stream",
    ):
        ...


@dataclass(frozen=True)
class MinIORawStorage:
    """Write crawl body and metadata to an S3-compatible MinIO bucket."""

    config: MinIORawStorageConfig
    client: ObjectStorageClient | None = None

    def write_result(self, result: CrawlResult) -> StoredObjectDocument:
        """Write a backend CrawlResult into MinIO raw storage."""

        if result.metadata is None:
            raise ValueError("crawl result must include metadata before storage")
        return self.write(result.metadata, result.body)

    def write(self, metadata: RawDocumentMetadata, body: bytes | None) -> StoredObjectDocument:
        """Write body and metadata objects, returning object URIs in metadata."""

        client = self._client()
        self._ensure_bucket(client)

        partition_prefix = _partition_prefix(self.config.root_prefix, metadata)
        stable_url_hash = metadata.url_hash or url_hash(str(metadata.url))
        body_sha256 = metadata.body_sha256
        body_bytes = metadata.body_bytes
        body_uri: str | None = None

        if body is not None:
            body_sha256 = sha256(body).hexdigest()
            body_bytes = len(body)
            body_key = _body_key(partition_prefix, metadata, stable_url_hash)
            body_uri = _uri(self.config.bucket, body_key)
            client.put_object(
                self.config.bucket,
                body_key,
                io.BytesIO(body),
                length=len(body),
                content_type=metadata.content_type or "application/octet-stream",
            )

        updated_metadata = metadata.model_copy(
            update={
                "url_hash": stable_url_hash,
                "body_path": body_uri if body_uri is not None else metadata.body_path,
                "body_sha256": body_sha256,
                "body_bytes": body_bytes,
            }
        )
        encoded_metadata = (
            json.dumps(updated_metadata.model_dump(mode="json"), ensure_ascii=False) + "\n"
        ).encode("utf-8")
        metadata_key = f"{partition_prefix}/meta/{stable_url_hash}.metadata.json"
        client.put_object(
            self.config.bucket,
            metadata_key,
            io.BytesIO(encoded_metadata),
            length=len(encoded_metadata),
            content_type="application/json",
        )

        return StoredObjectDocument(
            body_path=body_uri,
            metadata_path=_uri(self.config.bucket, metadata_key),
            metadata=updated_metadata,
        )

    def _client(self) -> ObjectStorageClient:
        if self.client is not None:
            return self.client
        return Minio(
            self.config.endpoint,
            access_key=self.config.access_key,
            secret_key=self.config.secret_key,
            secure=self.config.secure,
        )

    def _ensure_bucket(self, client: ObjectStorageClient) -> None:
        if not client.bucket_exists(self.config.bucket):
            client.make_bucket(self.config.bucket)


# 新增的metadata batch写
# 把多条 RawDocumentMetadata按 date/hour 分区，写成一个或多个 part-<batch_id>.jsonl
@dataclass(frozen=True)
class MinIOMetadataBatchWriter:
    """Write many raw metadata rows into one JSONL object per partition."""

    config: MinIORawStorageConfig
    client: ObjectStorageClient | None = None

    # 由于是批量写，所以这里接受的是list
    def write_batch(
        self,
        metadata_rows: list[RawDocumentMetadata],
        *,
        batch_id: str | None = None,
    ) -> list[StoredMetadataBatch]:
        """Write metadata rows grouped by date/hour partition."""

        if not metadata_rows:
            return []

        client = self._client()
        # 先确认bucket存在
        self._ensure_bucket(client)
        grouped_rows: dict[str, list[RawDocumentMetadata]] = {}
        # 先遍历metadata，补齐url_hash，并分组
        for metadata in metadata_rows:
            partition_prefix = _partition_prefix(self.config.root_prefix, metadata)
            stable_url_hash = metadata.url_hash or url_hash(str(metadata.url))
            updated_metadata = metadata.model_copy(update={"url_hash": stable_url_hash})
            grouped_rows.setdefault(partition_prefix, []).append(updated_metadata)

        stable_batch_id = batch_id or uuid4().hex
        written: list[StoredMetadataBatch] = []
        for partition_prefix, rows in sorted(grouped_rows.items()):
            # 将Json批量到JsonL里
            encoded = _encode_jsonl(rows)
            metadata_key = f"{partition_prefix}/meta/part-{stable_batch_id}.jsonl"
            # 写入对象
            client.put_object(
                self.config.bucket,
                metadata_key,
                io.BytesIO(encoded),
                length=len(encoded),
                content_type="application/x-ndjson",
            )
            written.append(
                StoredMetadataBatch(
                    metadata_path=_uri(self.config.bucket, metadata_key),
                    record_count=len(rows),
                )
            )
        return written

    def _client(self) -> ObjectStorageClient:
        if self.client is not None:
            return self.client
        return Minio(
            self.config.endpoint,
            access_key=self.config.access_key,
            secret_key=self.config.secret_key,
            secure=self.config.secure,
        )

    def _ensure_bucket(self, client: ObjectStorageClient) -> None:
        if not client.bucket_exists(self.config.bucket):
            client.make_bucket(self.config.bucket)

# 根据 fetched_at 生成对象分区
def _partition_prefix(root_prefix: str, metadata: RawDocumentMetadata) -> str:
    fetched_at = metadata.fetched_at.astimezone(timezone.utc)
    date = fetched_at.date().isoformat()
    hour = f"{fetched_at.hour:02d}"
    suffix = f"crawl/date={date}/hour={hour}"
    normalized_root = root_prefix.strip("/")
    return f"{normalized_root}/{suffix}" if normalized_root else suffix


def _body_key(partition_prefix: str, metadata: RawDocumentMetadata, stable_url_hash: str) -> str:
    suffix = _body_suffix(metadata.content_type)
    subdir = _body_subdir(metadata.content_type)
    return f"{partition_prefix}/{subdir}/{stable_url_hash}{suffix}"


def _uri(bucket: str, key: str) -> str:
    return f"s3a://{bucket}/{key}"


def _encode_jsonl(metadata_rows: list[RawDocumentMetadata]) -> bytes:
    lines = [json.dumps(row.model_dump(mode="json"), ensure_ascii=False) for row in metadata_rows]
    return ("\n".join(lines) + "\n").encode("utf-8")
