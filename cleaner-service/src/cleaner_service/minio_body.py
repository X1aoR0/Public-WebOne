"""MinIO reader for raw crawl body objects."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse

from minio import Minio

from cleaner_service.config import CleanerServiceConfig


@dataclass(frozen=True)
class ParsedS3Uri:
    bucket: str
    key: str


def parse_s3a_uri(uri: str) -> ParsedS3Uri:
    parsed = urlparse(uri)
    if parsed.scheme != "s3a" or not parsed.netloc or not parsed.path:
        raise ValueError(f"body_path must be an s3a URI: {uri}")
    return ParsedS3Uri(bucket=parsed.netloc, key=parsed.path.lstrip("/"))


@dataclass(frozen=True)
class MinIOBodyReader:
    config: CleanerServiceConfig
    client: Minio | None = None

    def read_body(self, body_path: str) -> bytes:
        parsed = parse_s3a_uri(body_path)
        client = self.client or Minio(
            self.config.minio_endpoint,
            access_key=self.config.minio_access_key,
            secret_key=self.config.minio_secret_key,
            secure=self.config.minio_secure,
        )
        response = client.get_object(parsed.bucket, parsed.key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()
