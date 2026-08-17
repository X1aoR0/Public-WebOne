from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from fetcher.kafka_worker import (
    KafkaFetcherWorker,
    WorkerBatchStatus,
    WorkerProcessStatus,
    decode_fetch_task,
    encode_worker_crawl_result,
)
from fetcher.crawl.context import CrawlContext
from fetcher.crawl.plugins import PluginFetchResult
from fetcher.crawl.router import CrawlPluginRouter, PluginRouteRule
from fetcher.models import CrawlRequest, CrawlResult, FetchMode, RawDocumentMetadata
from fetcher.request.profiles import DomainRequestProfile, RequestProfile, RequestProfileRegistry
from fetcher.storage import RawStorage


def test_decode_fetch_task_accepts_minimal_message() -> None:
    task = decode_fetch_task(
        json.dumps(
            {
                "url_hash": "hash-1",
                "task_id": "task-1",
                "url": "https://example.com/a?id=1",
            }
        )
    )

    assert task.url_hash == "hash-1"
    assert task.task_id == "task-1"
    assert task.url == "https://example.com/a?id=1"


def test_decode_fetch_task_rejects_missing_url() -> None:
    with pytest.raises(KeyError):
        decode_fetch_task(json.dumps({"url_hash": "hash-1", "task_id": "task-1"}))


def test_process_once_fetches_stores_and_produces_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log_path = tmp_path / "fetcher.jsonl"
    monkeypatch.setenv("WEBONE_FETCHER_LOG_PATH", str(log_path))
    consumer = _FakeConsumer(
        [
            _FakeMessage(
                value=json.dumps(
                    {
                        "url_hash": "frontier-hash",
                        "task_id": "task-1",
                        "url": "https://example.com/a?id=1",
                    }
                ).encode("utf-8")
            )
        ]
    )
    producer = _FakeProducer()
    backend = _FakeBackend()
    worker = KafkaFetcherWorker(
        backend=backend,
        playwright_backend=_FakePlaywrightBackend(),
        raw_storage=RawStorage(tmp_path),
        fetch_timeout_seconds=3.5,
        consumer=consumer,
        producer=producer,
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.PROCESSED
    assert result.task is not None
    assert result.task.url_hash == "frontier-hash"
    assert backend.seen_request is not None
    assert str(backend.seen_request.url) == "https://example.com/a?id=1"
    assert backend.seen_request.timeout_seconds == 3.5
    assert consumer.committed is True
    assert len(producer.messages) == 1

    produced = producer.messages[0]
    assert produced["topic"] == "crawl_results"
    assert produced["key"] == b"frontier-hash"
    payload = json.loads(produced["value"].decode("utf-8"))
    assert payload["url_hash"] == "frontier-hash"
    assert payload["task_id"] == "task-1"
    assert payload["status_code"] == 200
    assert payload["body_path"].endswith(".html")
    assert payload["metadata_path"].endswith(".metadata.json")
    assert payload["links"] == ["https://example.com/b?id=2"]

    log_events = [json.loads(line)["event"] for line in log_path.read_text(encoding="utf-8").splitlines()]
    assert "fetch_task_received" in log_events
    assert "fetch_started" in log_events
    assert "fetch_succeeded" in log_events
    assert "fetch_task_processed" in log_events


def test_worker_rejects_non_positive_fetch_timeout(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="fetch_timeout_seconds"):
        KafkaFetcherWorker(
            backend=_FakeBackend(),
            raw_storage=RawStorage(tmp_path),
            fetch_timeout_seconds=0,
            consumer=_FakeConsumer([]),
            producer=_FakeProducer(),
        )


def test_worker_configures_playwright_concurrency(tmp_path: Path) -> None:
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        raw_storage=RawStorage(tmp_path),
        playwright_concurrency=12,
        consumer=_FakeConsumer([]),
        producer=_FakeProducer(),
    )

    assert worker._playwright_backend.browser_concurrency == 12


def test_worker_rejects_non_positive_playwright_concurrency(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="playwright_concurrency"):
        KafkaFetcherWorker(
            backend=_FakeBackend(),
            raw_storage=RawStorage(tmp_path),
            playwright_concurrency=0,
            consumer=_FakeConsumer([]),
            producer=_FakeProducer(),
        )


def test_process_once_applies_domain_request_profile(tmp_path: Path) -> None:
    consumer = _FakeConsumer(
        [
            _FakeMessage(
                value=json.dumps(
                    {
                        "url_hash": "frontier-hash",
                        "task_id": "task-1",
                        "url": "https://www.example.com/a?id=1",
                    }
                ).encode("utf-8")
            )
        ]
    )
    backend = _FakeBackend()
    registry = RequestProfileRegistry(
        domain_profiles=(
            DomainRequestProfile(
                domain="example.com",
                profile=RequestProfile(headers={"User-Agent": "domain-agent", "X-Domain": "example"}),
            ),
        )
    )
    worker = KafkaFetcherWorker(
        backend=backend,
        raw_storage=RawStorage(tmp_path),
        request_profile_registry=registry,
        consumer=consumer,
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.PROCESSED
    assert backend.seen_request is not None
    assert backend.seen_request.headers["User-Agent"] == "domain-agent"
    assert backend.seen_request.headers["X-Domain"] == "example"


def test_process_once_uses_matching_crawl_plugin(tmp_path: Path) -> None:
    consumer = _FakeConsumer(
        [
            _FakeMessage(
                value=json.dumps(
                    {
                        "url_hash": "frontier-hash",
                        "task_id": "task-1",
                        "url": "https://plugin.example.com/a?id=1",
                    }
                ).encode("utf-8")
            )
        ]
    )
    plugin = _FakePlugin("plugin-route")
    router = CrawlPluginRouter(
        plugins={"plugin-route": plugin, "default_http": _FakePlugin("default_http")},
        rules=(PluginRouteRule(plugin_name="plugin-route", domains=("plugin.example.com",), priority=10),),
    )
    backend = _FakeBackend()
    worker = KafkaFetcherWorker(
        backend=backend,
        raw_storage=RawStorage(tmp_path),
        crawl_plugin_router=router,
        consumer=consumer,
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.PROCESSED
    assert plugin.seen_request is not None
    assert str(plugin.seen_request.url) == "https://plugin.example.com/a?id=1"
    assert backend.seen_request is None
    assert result.crawl_result is not None
    assert result.crawl_result.status_code == 201


def test_process_once_commits_before_fetching(tmp_path: Path) -> None:
    consumer = _FakeConsumer(
        [
            _FakeMessage(
                value=json.dumps(
                    {
                        "url_hash": "frontier-hash",
                        "task_id": "task-1",
                        "url": "https://example.com/a?id=1",
                    }
                ).encode("utf-8")
            )
        ]
    )
    backend = _FakeBackend(assert_committed_before_fetch=consumer)
    worker = KafkaFetcherWorker(
        backend=backend,
        raw_storage=RawStorage(tmp_path),
        consumer=consumer,
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.PROCESSED
    assert consumer.committed is True


def test_process_once_does_not_fetch_when_commit_fails(tmp_path: Path) -> None:
    consumer = _FakeConsumer(
        [
            _FakeMessage(
                value=json.dumps(
                    {
                        "url_hash": "frontier-hash",
                        "task_id": "task-1",
                        "url": "https://example.com/a?id=1",
                    }
                ).encode("utf-8")
            )
        ],
        commit_error=RuntimeError("commit failed"),
    )
    backend = _FakeBackend()
    worker = KafkaFetcherWorker(
        backend=backend,
        raw_storage=RawStorage(tmp_path),
        consumer=consumer,
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.CONSUME_FAILED
    assert result.task is not None
    assert result.error == "commit failed"
    assert backend.seen_request is None


def test_process_once_rejects_invalid_message(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log_path = tmp_path / "fetcher.jsonl"
    monkeypatch.setenv("WEBONE_FETCHER_LOG_PATH", str(log_path))
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        raw_storage=RawStorage(tmp_path),
        consumer=_FakeConsumer([_FakeMessage(value=b"{bad json")]),
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.INVALID_MESSAGE
    assert result.error is not None
    payload = json.loads(log_path.read_text(encoding="utf-8"))
    assert payload["event"] == "fetch_task_invalid"
    assert payload["error_type"] == "invalid_message"


def test_process_once_returns_no_message(tmp_path: Path) -> None:
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        raw_storage=RawStorage(tmp_path),
        consumer=_FakeConsumer([]),
        producer=_FakeProducer(),
    )

    result = worker.process_once(timeout_seconds=0)

    assert result.status is WorkerProcessStatus.NO_MESSAGE


def test_process_batch_fetches_claimed_tasks_concurrently(tmp_path: Path) -> None:
    messages = [
        _FakeMessage(
            value=json.dumps(
                {
                    "url_hash": f"frontier-hash-{index}",
                    "task_id": f"task-{index}",
                    "url": f"https://example.com/a?id={index}",
                }
            ).encode("utf-8")
        )
        for index in range(4)
    ]
    consumer = _FakeConsumer(messages)
    producer = _FakeProducer()
    backend = _SlowFakeBackend()
    playwright_backend = _FakePlaywrightBackend()
    worker = KafkaFetcherWorker(
        backend=backend,
        playwright_backend=playwright_backend,
        raw_storage=RawStorage(tmp_path),
        consumer=consumer,
        producer=producer,
    )

    result = worker.process_batch(batch_size=4, concurrency=2, timeout_seconds=0)

    assert result.status is WorkerBatchStatus.PROCESSED
    assert result.requested_count == 4
    assert result.claimed_count == 4
    assert result.processed_count == 4
    assert result.failed_count == 0
    assert len(result.results) == 4
    assert consumer.commit_count == 4
    assert len(producer.messages) == 4
    assert backend.max_in_flight == 2
    # 整批只 open/close 一次 backend session，供并发 fetch 复用。
    assert backend.open_count == 1
    assert backend.close_count == 1
    assert playwright_backend.open_count == 1
    assert playwright_backend.close_count == 1


def test_process_batch_opens_and_closes_crawl_plugins(tmp_path: Path) -> None:
    messages = [
        _FakeMessage(
            value=json.dumps(
                {
                    "url_hash": f"frontier-hash-{index}",
                    "task_id": f"task-{index}",
                    "url": f"https://plugin.example.com/a?id={index}",
                }
            ).encode("utf-8")
        )
        for index in range(2)
    ]
    plugin = _LifecyclePlugin("plugin-route")
    router = CrawlPluginRouter(
        plugins={"plugin-route": plugin, "default_http": _FakePlugin("default_http")},
        rules=(PluginRouteRule(plugin_name="plugin-route", domains=("plugin.example.com",), priority=10),),
    )
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        playwright_backend=_FakePlaywrightBackend(),
        raw_storage=RawStorage(tmp_path),
        crawl_plugin_router=router,
        consumer=_FakeConsumer(messages),
        producer=_FakeProducer(),
    )

    result = worker.process_batch(batch_size=2, concurrency=2, timeout_seconds=0)

    assert result.status is WorkerBatchStatus.PROCESSED
    assert plugin.open_count == 1
    assert plugin.close_count == 1
    assert plugin.fetch_count == 2


def test_process_batch_closes_backend_when_plugin_open_fails(tmp_path: Path) -> None:
    messages = [
        _FakeMessage(
            value=json.dumps(
                {
                    "url_hash": "frontier-hash",
                    "task_id": "task-1",
                    "url": "https://plugin.example.com/a",
                }
            ).encode("utf-8")
        )
    ]
    plugin = _FailingOpenPlugin("plugin-route")
    router = CrawlPluginRouter(
        plugins={"plugin-route": plugin, "default_http": _FakePlugin("default_http")},
        rules=(PluginRouteRule(plugin_name="plugin-route", domains=("plugin.example.com",), priority=10),),
    )
    backend = _SlowFakeBackend()
    worker = KafkaFetcherWorker(
        backend=backend,
        playwright_backend=_FakePlaywrightBackend(),
        raw_storage=RawStorage(tmp_path),
        crawl_plugin_router=router,
        consumer=_FakeConsumer(messages),
        producer=_FakeProducer(),
    )

    with pytest.raises(RuntimeError, match="plugin open failed"):
        worker.process_batch(batch_size=1, concurrency=1, timeout_seconds=0)

    assert backend.open_count == 1
    assert backend.close_count == 1


def test_process_batch_without_backend_lifecycle_hooks(tmp_path: Path) -> None:
    # backend 不实现 open/close 时，批处理应正常完成而不报错。
    messages = [
        _FakeMessage(
            value=json.dumps(
                {
                    "url_hash": f"frontier-hash-{index}",
                    "task_id": f"task-{index}",
                    "url": f"https://example.com/a?id={index}",
                }
            ).encode("utf-8")
        )
        for index in range(2)
    ]
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        playwright_backend=_FakePlaywrightBackend(),
        raw_storage=RawStorage(tmp_path),
        consumer=_FakeConsumer(messages),
        producer=_FakeProducer(),
    )

    result = worker.process_batch(batch_size=2, concurrency=2, timeout_seconds=0)

    assert result.status is WorkerBatchStatus.PROCESSED
    assert result.processed_count == 2
    assert not hasattr(_FakeBackend, "open")


def test_process_batch_returns_no_message_when_empty(tmp_path: Path) -> None:
    worker = KafkaFetcherWorker(
        backend=_FakeBackend(),
        playwright_backend=_FakePlaywrightBackend(),
        raw_storage=RawStorage(tmp_path),
        consumer=_FakeConsumer([]),
        producer=_FakeProducer(),
    )

    result = worker.process_batch(batch_size=4, concurrency=2, timeout_seconds=0)

    assert result.status is WorkerBatchStatus.NO_MESSAGE
    assert result.claimed_count == 0
    assert result.processed_count == 0
    assert result.failed_count == 0


def test_encode_worker_crawl_result_outputs_json() -> None:
    encoded = encode_worker_crawl_result(
        frontier_result("hash-1", "task-1", status_code=200)
    )

    payload = json.loads(encoded)
    assert payload["url_hash"] == "hash-1"
    assert payload["task_id"] == "task-1"
    assert payload["status_code"] == 200


def frontier_result(url_hash: str, task_id: str, status_code: int):
    from frontier.models import CrawlResult as FrontierCrawlResult

    return FrontierCrawlResult(
        url_hash=url_hash,
        task_id=task_id,
        status_code=status_code,
    )


class _FakeBackend:
    name = "fake"

    def __init__(self, assert_committed_before_fetch: "_FakeConsumer | None" = None) -> None:
        self.seen_request: CrawlRequest | None = None
        self.assert_committed_before_fetch = assert_committed_before_fetch

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        if self.assert_committed_before_fetch is not None:
            assert self.assert_committed_before_fetch.committed is True
        self.seen_request = request
        metadata = RawDocumentMetadata(
            url=request.url,
            url_hash="frontier-hash",
            final_url=request.url,
            fetch_mode=FetchMode.HTTP,
            status_code=200,
            content_type="text/html; charset=utf-8",
            elapsed_ms=7,
            links=["https://example.com/b?id=2"],
            fetched_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>ok</title>",
            success=True,
        )


class _SlowFakeBackend:
    name = "slow-fake"

    def __init__(self) -> None:
        self.in_flight = 0
        self.max_in_flight = 0
        self.open_count = 0
        self.close_count = 0

    async def open(self) -> None:
        self.open_count += 1

    async def close(self) -> None:
        self.close_count += 1

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        await asyncio.sleep(0.01)
        self.in_flight -= 1
        parsed_id = str(request.url).rsplit("=", 1)[-1]
        metadata = RawDocumentMetadata(
            url=request.url,
            url_hash=f"frontier-hash-{parsed_id}",
            final_url=request.url,
            fetch_mode=FetchMode.HTTP,
            status_code=200,
            content_type="text/html; charset=utf-8",
            elapsed_ms=7,
            links=[],
            fetched_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>ok</title>",
            success=True,
        )


class _FakePlaywrightBackend:
    name = "playwright"

    def __init__(self) -> None:
        self.open_count = 0
        self.close_count = 0
        self.seen_request: CrawlRequest | None = None

    async def open(self) -> None:
        self.open_count += 1

    async def close(self) -> None:
        self.close_count += 1

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        return await self.render_page(request)

    async def render_page(self, request: CrawlRequest, page_handler=None) -> CrawlResult:
        self.seen_request = request
        metadata = RawDocumentMetadata(
            url=request.url,
            final_url=request.url,
            fetch_mode=FetchMode.RENDER,
            status_code=200,
            content_type="text/html; charset=utf-8",
            elapsed_ms=7,
            links=[],
            fetched_at=datetime(2026, 8, 5, 12, 0, tzinfo=timezone.utc),
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>render</title>",
            success=True,
        )


class _FakePlugin:
    def __init__(self, name: str) -> None:
        self.name = name
        self.seen_request: CrawlRequest | None = None

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        self.seen_request = request
        metadata = RawDocumentMetadata(
            url=request.url,
            url_hash="frontier-hash",
            final_url=request.url,
            fetch_mode=FetchMode.HTTP,
            status_code=201,
            content_type="text/html; charset=utf-8",
            elapsed_ms=7,
            links=[],
            fetched_at=datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
        )
        return PluginFetchResult(
            plugin_name=self.name,
            crawl_result=CrawlResult(
                request=request,
                metadata=metadata,
                body=b"<!doctype html><title>plugin</title>",
                success=True,
            ),
        )


class _LifecyclePlugin(_FakePlugin):
    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.open_count = 0
        self.close_count = 0
        self.fetch_count = 0

    async def open(self) -> None:
        self.open_count += 1

    async def close(self) -> None:
        self.close_count += 1

    async def fetch(self, context: CrawlContext, request: CrawlRequest) -> PluginFetchResult:
        self.fetch_count += 1
        return await super().fetch(context, request)


class _FailingOpenPlugin(_LifecyclePlugin):
    async def open(self) -> None:
        self.open_count += 1
        raise RuntimeError("plugin open failed")


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage], commit_error: Exception | None = None) -> None:
        self.messages = messages
        self.commit_error = commit_error
        self.subscribed: list[str] | None = None
        self.committed = False
        self.commit_count = 0
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout: float):
        if not self.messages:
            return None
        return self.messages.pop(0)

    def commit(self, message, asynchronous: bool) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        self.committed = True
        self.commit_count += 1

    def close(self) -> None:
        self.closed = True


class _FakeProducer:
    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery) -> None:
        self.messages.append({"topic": topic, "key": key, "value": value})
        on_delivery(None, _FakeProducedMessage(topic, 0, len(self.messages) - 1))

    def flush(self) -> None:
        return None


class _FakeMessage:
    def __init__(self, value: bytes, error=None) -> None:
        self._value = value
        self._error = error

    def value(self) -> bytes:
        return self._value

    def error(self):
        return self._error


class _FakeProducedMessage:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset
