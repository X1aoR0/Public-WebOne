import json

from cleaner_service.config import CleanerServiceConfig
from cleaner_service.models import LlmReview
from cleaner_service.worker import CleanerProcessStatus, CleanerServiceWorker


class _FakeMessage:
    def __init__(self, payload: dict | None = None, error=None, raw: bytes | None = None) -> None:
        self._payload = payload
        self._error = error
        self._raw = raw

    def value(self) -> bytes:
        if self._raw is not None:
            return self._raw
        return json.dumps(self._payload).encode("utf-8")

    def error(self):
        return self._error


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage]) -> None:
        self.messages = messages
        self.subscribed = []
        self.commit_count = 0
        self.closed = False

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout_seconds):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message, asynchronous: bool):
        self.commit_count += 1

    def close(self):
        self.closed = True


class _FakeBodyReader:
    def __init__(self, body: bytes | None = None) -> None:
        self.paths = []
        self.body = body or (
            b"<html><head><title>T</title></head><body><h1>H</h1>"
            b"<p>Useful body for cleaner service with enough visible text to pass the minimum "
            b"length threshold before AI review is considered.</p></body></html>"
        )

    def read_body(self, body_path: str) -> bytes:
        self.paths.append(body_path)
        return self.body


class _FakeWriter:
    def __init__(self) -> None:
        self.writes = []

    def write_llm_review(self, object_key, review):
        self.writes.append((object_key, review))
        return f"s3a://webone/{object_key}"


class _FakeReviewer:
    def review(self, prepared_input):
        return LlmReview(
            url=prepared_input.url,
            url_hash=prepared_input.url_hash,
            domain=prepared_input.domain,
            title_hint=prepared_input.title_hint,
            prepared_text=prepared_input.prepared_text,
            fetched_at=prepared_input.fetched_at,
            prompt_version="test",
            model="fake",
            decision="accept",
            page_type="content_page",
            score=88,
            confidence=0.9,
            training_text="clean text",
            reason="useful",
        )


def _config() -> CleanerServiceConfig:
    return CleanerServiceConfig(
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
        llm_api_key="secret",
        log_path=None,
        review_sample_rate=1,
        priority_domains=("example-a.test",),
    )


def _payload(
    status_code: int = 200,
    body_path: str | None = "s3a://webone/raw/body.html",
    domain: str = "example.com",
    url_hash: str = "hash",
) -> dict:
    return {
        "url_hash": url_hash,
        "task_id": "task",
        "status_code": status_code,
        "final_url": f"https://{domain}/a",
        "body_path": body_path,
        "body_sha256": "body",
        "body_bytes": 42,
        "fetched_at": "2026-08-14T03:04:05Z",
    }


def test_worker_processes_message_writes_review_and_commits() -> None:
    consumer = _FakeConsumer([_FakeMessage(_payload())])
    reader = _FakeBodyReader()
    writer = _FakeWriter()
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=reader,
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.PROCESSED
    assert result.output_path == "silver/llm_review/date=2026-08-14/hour=03/hash.json"
    assert result.written_uri == "s3a://webone/silver/llm_review/date=2026-08-14/hour=03/hash.json"
    assert reader.paths == ["s3a://webone/raw/body.html"]
    assert writer.writes[0][1].training_text == "clean text"
    assert consumer.commit_count == 1


def test_worker_writes_local_reject_for_non_200_and_commits() -> None:
    consumer = _FakeConsumer([_FakeMessage(_payload(status_code=403))])
    writer = _FakeWriter()
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.PROCESSED
    assert result.error == "local reject: non-200 status"
    assert writer.writes[0][1].model == "local-filter"
    assert writer.writes[0][1].page_type == "blocked_or_error"
    assert writer.writes[0][1].training_text is None
    assert consumer.commit_count == 1


def test_worker_writes_local_reject_for_missing_body_path() -> None:
    consumer = _FakeConsumer([_FakeMessage(_payload(body_path=None))])
    writer = _FakeWriter()
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.PROCESSED
    assert result.error == "local reject: missing body_path"
    assert writer.writes[0][1].page_type == "blocked_or_error"
    assert writer.writes[0][1].reason == "missing body_path"
    assert consumer.commit_count == 1


def test_worker_writes_local_reject_for_short_prepared_text() -> None:
    consumer = _FakeConsumer([_FakeMessage(_payload())])
    writer = _FakeWriter()
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(body=b"<html><body><p>x</p></body></html>"),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.PROCESSED
    assert result.error == "local reject: short prepared text"
    assert writer.writes[0][1].model == "local-filter"
    assert writer.writes[0][1].page_type == "junk_page"
    assert consumer.commit_count == 1


def test_worker_priority_domain_always_calls_ai() -> None:
    messages = [_FakeMessage(_payload(domain="example-a.test", url_hash=f"hash-{index}")) for index in range(3)]
    consumer = _FakeConsumer(messages)
    writer = _FakeWriter()
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    for _ in range(3):
        assert worker.process_once(timeout_seconds=0).status == CleanerProcessStatus.PROCESSED

    assert len(writer.writes) == 3
    assert all(item[1].model == "fake" for item in writer.writes)
    assert consumer.commit_count == 3


def test_worker_samples_non_priority_domains_and_commits_skips() -> None:
    messages = [_FakeMessage(_payload(url_hash=f"{index:016x}" + "0" * 48)) for index in range(10)]
    consumer = _FakeConsumer(messages)
    writer = _FakeWriter()
    config = _config()
    config = CleanerServiceConfig(**{**config.__dict__, "review_sample_rate": 10})
    worker = CleanerServiceWorker(
        config,
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    results = [worker.process_once(timeout_seconds=0) for _ in range(10)]

    assert results[0].status == CleanerProcessStatus.PROCESSED
    assert all(result.status == CleanerProcessStatus.SKIPPED for result in results[1:])
    assert all(result.error == "sample skipped" for result in results[1:])
    assert len(writer.writes) == 1
    assert writer.writes[0][1].sample_rate == 10
    assert consumer.commit_count == 10


def test_worker_samples_before_local_reject_filters() -> None:
    messages = [
        _FakeMessage(_payload(status_code=403, url_hash=f"{index:016x}" + "0" * 48))
        for index in range(10)
    ]
    consumer = _FakeConsumer(messages)
    writer = _FakeWriter()
    config = _config()
    config = CleanerServiceConfig(**{**config.__dict__, "review_sample_rate": 10})
    worker = CleanerServiceWorker(
        config,
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=writer,
        reviewer=_FakeReviewer(),
    )

    results = [worker.process_once(timeout_seconds=0) for _ in range(10)]

    assert results[0].status == CleanerProcessStatus.PROCESSED
    assert all(result.status == CleanerProcessStatus.SKIPPED for result in results[1:])
    assert len(writer.writes) == 1
    assert writer.writes[0][1].page_type == "blocked_or_error"
    assert writer.writes[0][1].sample_rate == 10
    assert consumer.commit_count == 10


def test_worker_invalid_message_does_not_commit() -> None:
    consumer = _FakeConsumer([_FakeMessage(raw=b"{bad json")])
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=_FakeWriter(),
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.INVALID_MESSAGE
    assert consumer.commit_count == 0


def test_worker_returns_no_message() -> None:
    consumer = _FakeConsumer([])
    worker = CleanerServiceWorker(
        _config(),
        consumer=consumer,
        body_reader=_FakeBodyReader(),
        writer=_FakeWriter(),
        reviewer=_FakeReviewer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status == CleanerProcessStatus.NO_MESSAGE
