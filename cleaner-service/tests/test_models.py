from cleaner_service.models import CrawlResultRef


def test_crawl_result_ref_reads_common_payload_shapes() -> None:
    payload = {
        "url": "https://example.com/a",
        "metadata": {
            "final_url": "https://example.com/a",
            "url_hash": "hash",
            "domain": "example.com",
            "status_code": "200",
            "content_type": "text/html",
            "body_sha256": "body",
            "body_bytes": "42",
            "fetched_at": "2026-08-14T03:04:05Z",
        },
        "storage": {
            "body_path": "s3a://webone/raw/crawl/date=2026-08-14/hour=03/html/hash.html",
        },
    }

    result = CrawlResultRef.from_payload(payload)

    assert result.url == "https://example.com/a"
    assert result.final_url == "https://example.com/a"
    assert result.url_hash == "hash"
    assert result.domain == "example.com"
    assert result.status_code == 200
    assert result.body_path == "s3a://webone/raw/crawl/date=2026-08-14/hour=03/html/hash.html"
    assert result.url_hash == "hash"


def test_crawl_result_ref_reads_frontier_crawl_result_shape() -> None:
    payload = {
        "url_hash": "hash",
        "task_id": "task",
        "status_code": 200,
        "final_url": "https://example.com/a",
        "body_path": "s3a://webone/raw/crawl/date=2026-08-14/hour=03/html/hash.html",
        "body_sha256": "body",
        "body_bytes": 42,
        "fetched_at": "2026-08-14T03:04:05Z",
    }

    result = CrawlResultRef.from_payload(payload)

    assert result.url == "https://example.com/a"
    assert result.final_url == "https://example.com/a"
    assert result.url_hash == "hash"
    assert result.domain == "example.com"
    assert result.status_code == 200
    assert result.body_path == "s3a://webone/raw/crawl/date=2026-08-14/hour=03/html/hash.html"
