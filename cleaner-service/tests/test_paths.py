from datetime import datetime, timezone

from cleaner_service.models import CrawlResultRef
from cleaner_service.paths import dataset_paths, hash_url, object_key, partition_from_result, safe_url_hash


def test_partition_from_result_uses_fetched_at_utc() -> None:
    result = CrawlResultRef(
        url="https://example.com",
        url_hash="hash",
        fetched_at=datetime(2026, 8, 14, 3, 4, 5, tzinfo=timezone.utc),
    )

    assert partition_from_result(result) == ("2026-08-14", "03")


def test_dataset_paths_are_partitioned_by_url() -> None:
    result = CrawlResultRef(
        url="https://example.com/a?x=1",
        url_hash="hash/with:unsafe",
        fetched_at=datetime(2026, 8, 14, 3, 4, 5, tzinfo=timezone.utc),
    )

    paths = dataset_paths("", result)

    assert paths.llm_review == "silver/llm_review/date=2026-08-14/hour=03/hash_with_unsafe.json"


def test_object_key_honors_root_prefix() -> None:
    assert object_key("tenant-a", "silver/llm_review", "2026-08-14", "03", "doc") == (
        "tenant-a/silver/llm_review/date=2026-08-14/hour=03/doc.json"
    )
    assert safe_url_hash("hash/with:unsafe") == "hash_with_unsafe"
    assert len(hash_url("https://example.com/a?x=1")) == 64
