"""MinIO writer for cleaner-service facts."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass

from minio import Minio

from cleaner_service.config import CleanerServiceConfig
from cleaner_service.models import LlmReview


@dataclass(frozen=True)
class MinIOJsonWriter:
    config: CleanerServiceConfig
    client: Minio | None = None

    def write_llm_review(self, object_key: str, review: LlmReview) -> str:
        client = self.client or Minio(
            self.config.minio_endpoint,
            access_key=self.config.minio_access_key,
            secret_key=self.config.minio_secret_key,
            secure=self.config.minio_secure,
        )
        if not client.bucket_exists(self.config.minio_bucket):
            client.make_bucket(self.config.minio_bucket)

        body = (json.dumps(review.model_dump(mode="json"), ensure_ascii=False) + "\n").encode("utf-8")
        client.put_object(
            self.config.minio_bucket,
            object_key,
            io.BytesIO(body),
            length=len(body),
            content_type="application/json",
        )
        return f"s3a://{self.config.minio_bucket}/{object_key}"
