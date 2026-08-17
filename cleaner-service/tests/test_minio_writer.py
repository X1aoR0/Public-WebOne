from datetime import datetime, timezone
import json

from cleaner_service.config import CleanerServiceConfig
from cleaner_service.minio_writer import MinIOJsonWriter
from cleaner_service.models import LlmReview


class _FakeMinio:
    def __init__(self) -> None:
        self.created = False
        self.objects = []

    def bucket_exists(self, bucket_name: str) -> bool:
        return self.created

    def make_bucket(self, bucket_name: str) -> None:
        self.created = True

    def put_object(self, bucket_name, object_name, data, length, content_type):
        body = data.read()
        self.objects.append((bucket_name, object_name, body, length, content_type))


def test_minio_writer_writes_llm_review_json() -> None:
    client = _FakeMinio()
    config = CleanerServiceConfig(
        env="test",
        kafka_bootstrap="kafka",
        crawl_results_topic="crawl_results",
        group_id="group",
        minio_endpoint="localhost:9000",
        minio_bucket="webone",
        minio_access_key="access",
        minio_secret_key="secret",
        minio_secure=False,
        llm_base_url="https://llm.example.com",
        llm_model="llm-chat",
        llm_api_key=None,
        log_path=None,
    )
    review = LlmReview(
        url="https://example.com/a",
        url_hash="hash",
        domain="example.com",
        title_hint="Title",
        prepared_text="Body",
        fetched_at=datetime(2026, 8, 14, 3, 4, 5, tzinfo=timezone.utc),
        prompt_version="v1",
        model="llm-chat",
        decision="accept",
        page_type="content_page",
        score=88,
        confidence=0.9,
        training_text="clean text",
        reason="useful",
    )

    uri = MinIOJsonWriter(config, client=client).write_llm_review(
        "silver/llm_review/date=2026-08-14/hour=03/hash.json",
        review,
    )

    assert uri == "s3a://webone/silver/llm_review/date=2026-08-14/hour=03/hash.json"
    assert client.created
    bucket, key, body, length, content_type = client.objects[0]
    assert bucket == "webone"
    assert key == "silver/llm_review/date=2026-08-14/hour=03/hash.json"
    assert length == len(body)
    assert content_type == "application/json"
    assert json.loads(body)["training_text"] == "clean text"
