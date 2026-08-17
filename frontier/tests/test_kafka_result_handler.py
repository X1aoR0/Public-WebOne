from __future__ import annotations

import json
import uuid

import pytest

from frontier.kafka.result_handler import (
    KafkaResultHandler,
    KafkaResultStatus,
    decode_crawl_result,
)
from frontier.models import CrawlResult, ResultStatus, URLSubmitStatus, URLTaskStatus
from frontier.scheduler import FrontierScheduler
from frontier.store.redis import RedisFrontierStore

pytest.importorskip("confluent_kafka")
pytest.importorskip("redis")

from confluent_kafka import Producer  # noqa: E402


BOOTSTRAP_SERVERS = "localhost:9092"
CRAWL_RESULTS_TOPIC = "crawl_results"


@pytest.fixture()
def redis_store() -> RedisFrontierStore:
    store = RedisFrontierStore(namespace=f"webone:test:{uuid.uuid4().hex}")
    try:
        store.ping()
    except Exception as exc:  # pragma: no cover - depends on local Redis service
        pytest.skip(f"Redis is not available: {exc}")
    yield store
    store.clear_namespace()


def test_decode_crawl_result_accepts_minimal_json() -> None:
    result = decode_crawl_result(
        json.dumps(
            {
                "url_hash": "hash-1",
                "task_id": "task-1",
                "status_code": 200,
                "links": ["https://example.com/b?id=2"],
            }
        )
    )

    assert result.url_hash == "hash-1"
    assert result.task_id == "task-1"
    assert result.status_code == 200
    assert result.links == ["https://example.com/b?id=2"]
    assert result.succeeded


def test_decode_crawl_result_rejects_missing_task() -> None:
    with pytest.raises(KeyError):
        decode_crawl_result(json.dumps({"url_hash": "hash-1", "status_code": 200}))


def test_handle_message_marks_done_and_submits_links(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/a?id=1")
    dispatched = scheduler.prepare_dispatch("dispatcher-1")
    assert dispatched is not None
    handler = KafkaResultHandler(scheduler=scheduler)

    result = CrawlResult(
        url_hash=dispatched.task.url_hash,
        task_id=dispatched.task_id,
        status_code=200,
        fetched_at="2026-08-02T10:00:00Z",
        links=["https://example.com/b?id=2&utm_source=x#top"],
    )
    handled = handler.handle_message(encode_test_crawl_result(result))

    assert handled.status is KafkaResultStatus.HANDLED
    assert handled.handling is not None
    assert handled.handling.status is ResultStatus.DONE
    assert handled.handling.task is not None
    assert handled.handling.task.status is URLTaskStatus.DONE
    assert [item.status for item in handled.handling.submitted_links] == [URLSubmitStatus.READY]

    next_task = scheduler.next_task()
    assert next_task is not None
    assert next_task.normalized_url == "https://example.com/b?id=2"


def test_handle_message_marks_dead_on_failure(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/missing")
    dispatched = scheduler.prepare_dispatch("dispatcher-1")
    assert dispatched is not None
    handler = KafkaResultHandler(scheduler=scheduler)

    handled = handler.handle_message(
        encode_test_crawl_result(
            CrawlResult(
                url_hash=dispatched.task.url_hash,
                task_id=dispatched.task_id,
                status_code=404,
            )
        )
    )

    assert handled.status is KafkaResultStatus.HANDLED
    assert handled.handling is not None
    assert handled.handling.status is ResultStatus.DEAD
    assert handled.handling.task is not None
    assert handled.handling.task.last_error == "http_404"


def test_handle_message_rejects_invalid_json(redis_store: RedisFrontierStore) -> None:
    handler = KafkaResultHandler(scheduler=FrontierScheduler(store=redis_store))

    handled = handler.handle_message("{bad json")

    assert handled.status is KafkaResultStatus.INVALID_MESSAGE
    assert handled.error is not None


def test_poll_once_commits_invalid_message() -> None:
    message = _FakeMessage(b"{bad json")
    consumer = _FakeConsumer([message])
    handler = KafkaResultHandler(
        scheduler=object(),
        topic="crawl_results",
        consumer=consumer,
    )

    handled = handler.poll_once(timeout_seconds=0.1)

    assert handled.status is KafkaResultStatus.INVALID_MESSAGE
    assert consumer.committed_messages == [message]


def test_kafka_poll_once_handles_crawl_result(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    url_id = uuid.uuid4().hex
    topic = f"crawl_results_test_{url_id}"
    scheduler.submit(f"https://example.com/a?id={url_id}")
    dispatched = scheduler.prepare_dispatch("dispatcher-1")
    assert dispatched is not None

    result = CrawlResult(
        url_hash=dispatched.task.url_hash,
        task_id=dispatched.task_id,
        status_code=200,
        fetched_at="2026-08-02T10:00:00Z",
    )
    produce_result(result, topic=topic)

    handler = KafkaResultHandler(
        scheduler=scheduler,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic=topic,
        group_id=f"webone-test-{uuid.uuid4().hex}",
    )
    try:
        handled = poll_until_handled(handler, dispatched.task.url_hash)
    finally:
        handler.close()

    assert handled.status is KafkaResultStatus.HANDLED
    assert handled.handling is not None
    assert handled.handling.status is ResultStatus.DONE


def produce_result(result: CrawlResult, topic: str = CRAWL_RESULTS_TOPIC) -> None:
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "webone-test-result-producer",
        }
    )
    delivery = {}

    def on_delivery(error, message) -> None:
        delivery["error"] = error
        delivery["message"] = message

    producer.produce(
        topic,
        key=result.url_hash.encode("utf-8"),
        value=encode_test_crawl_result(result).encode("utf-8"),
        on_delivery=on_delivery,
    )
    producer.flush()
    if delivery.get("error") is not None:  # pragma: no cover - depends on local Kafka service
        pytest.skip(f"Kafka is not available: {delivery['error']}")


def poll_until_handled(handler: KafkaResultHandler, expected_url_hash: str):
    for _ in range(20):
        handled = handler.poll_once(timeout_seconds=0.5)
        if handled.status is not KafkaResultStatus.HANDLED:
            continue
        if handled.handling is None or handled.handling.task is None:
            continue
        if handled.handling.task.url_hash == expected_url_hash:
            return handled
    pytest.fail("crawl result was not consumed")


def encode_test_crawl_result(result: CrawlResult) -> str:
    return json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True)


class _FakeConsumer:
    def __init__(self, messages: list["_FakeMessage"]) -> None:
        self.messages = messages
        self.subscriptions: list[list[str]] = []
        self.committed_messages: list[_FakeMessage] = []

    def subscribe(self, topics: list[str]) -> None:
        self.subscriptions.append(topics)

    def poll(self, _timeout_seconds: float):
        if not self.messages:
            return None
        return self.messages.pop(0)

    def commit(self, *, message, asynchronous: bool) -> None:
        assert asynchronous is False
        self.committed_messages.append(message)

    def close(self) -> None:
        return


class _FakeMessage:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def error(self):
        return None

    def value(self) -> bytes:
        return self._value
