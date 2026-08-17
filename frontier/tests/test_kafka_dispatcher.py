from __future__ import annotations

import json
import uuid

import pytest

from frontier.kafka.dispatcher import (
    DispatchStatus,
    KafkaTaskDispatcher,
    KafkaTaskQueueDepth,
    encode_dispatched_task,
)
from frontier.models import DispatchedTask, FrontierTask, URLTaskStatus
from frontier.scheduler import FrontierScheduler
from frontier.store.redis import RedisFrontierStore

pytest.importorskip("confluent_kafka")
pytest.importorskip("redis")

from confluent_kafka import Consumer, KafkaException, TopicPartition  # noqa: E402


BOOTSTRAP_SERVERS = "localhost:9092"
FETCH_TASKS_TOPIC = "fetch_tasks"


@pytest.fixture()
def redis_store() -> RedisFrontierStore:
    store = RedisFrontierStore(namespace=f"webone:test:{uuid.uuid4().hex}")
    try:
        store.ping()
    except Exception as exc:  # pragma: no cover - depends on local Redis service
        pytest.skip(f"Redis is not available: {exc}")
    yield store
    store.clear_namespace()


def make_dispatched_task() -> DispatchedTask:
    task = FrontierTask(
        original_url="https://Example.com/a?id=1&utm_source=x#top",
        normalized_url="https://example.com/a?id=1",
        url_hash="hash-1",
        domain="example.com",
        status=URLTaskStatus.DISPATCHED,
        dispatcher_id="dispatcher-1",
        task_id="task-1",
        dispatched_at=123.0,
    )
    return DispatchedTask(
        task=task,
        task_id="task-1",
        dispatcher_id="dispatcher-1",
        dispatched_at=123.0,
    )


def test_encode_dispatched_task_outputs_fetch_task_json() -> None:
    payload = json.loads(encode_dispatched_task(make_dispatched_task()))

    assert payload == {
        "task_id": "task-1",
        "url": "https://example.com/a?id=1",
        "url_hash": "hash-1",
    }


def test_dispatch_one_logs_no_task(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    log_path = tmp_path / "frontier.jsonl"
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_PATH", str(log_path))
    dispatcher = KafkaTaskDispatcher(
        scheduler=FrontierScheduler(store=_EmptyStore()),
        producer=_FakeProducer(),
    )

    result = dispatcher.dispatch_one("dispatcher-1")

    assert result.status is DispatchStatus.NO_TASK
    payload = json.loads(log_path.read_text(encoding="utf-8"))
    assert payload["event"] == "dispatch_no_task"


def test_dispatch_one_logs_dispatched(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    log_path = tmp_path / "frontier.jsonl"
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_PATH", str(log_path))
    dispatcher = KafkaTaskDispatcher(
        scheduler=FrontierScheduler(store=_OneTaskStore(make_dispatched_task())),
        topic="fetch_tasks_test",
        producer=_FakeProducer(),
    )

    result = dispatcher.dispatch_one("dispatcher-1")

    assert result.status is DispatchStatus.DISPATCHED
    payload = json.loads(log_path.read_text(encoding="utf-8"))
    assert payload["event"] == "dispatch_task"
    assert payload["trace_id"] == "task-1"
    assert payload["url_hash"] == "hash-1"
    assert payload["kafka_topic"] == "fetch_tasks_test"


def test_dispatch_one_releases_task_when_produce_fails(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/a")
    assert submitted.task is not None
    dispatcher = KafkaTaskDispatcher(
        scheduler=scheduler,
        topic="fetch_tasks_test",
        producer=_FailingProducer(),
    )

    failed = dispatcher.dispatch_one("dispatcher-1")
    redispatched = scheduler.prepare_dispatch("dispatcher-2")

    assert failed.status is DispatchStatus.PRODUCE_FAILED
    assert failed.dispatched_task is not None
    assert failed.dispatched_task.task.status is URLTaskStatus.READY
    assert redispatched is not None
    assert redispatched.task.url_hash == submitted.task.url_hash
    assert redispatched.task.task_id != failed.dispatched_task.task_id


def test_kafka_dispatch_one_publishes_fetch_task(redis_store: RedisFrontierStore) -> None:
    url_id = uuid.uuid4().hex
    raw_url = f"https://Example.com/a?id={url_id}&utm_source=x#top"
    topic = f"fetch_tasks_test_{url_id}"
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit(raw_url)
    dispatcher = KafkaTaskDispatcher(
        scheduler=scheduler,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic=topic,
    )

    result = dispatcher.dispatch_one("dispatcher-1")

    assert result.status is DispatchStatus.DISPATCHED
    assert result.dispatched_task is not None
    assert result.topic == topic
    message = consume_by_key(topic, result.dispatched_task.task.url_hash)
    assert message is not None
    assert message["url_hash"] == result.dispatched_task.task.url_hash
    assert message["task_id"] == result.dispatched_task.task_id
    assert message["url"] == f"https://example.com/a?id={url_id}"


def test_kafka_dispatch_one_returns_no_task(redis_store: RedisFrontierStore) -> None:
    dispatcher = KafkaTaskDispatcher(
        scheduler=FrontierScheduler(store=redis_store),
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic=FETCH_TASKS_TOPIC,
    )

    result = dispatcher.dispatch_one("dispatcher-1")

    assert result.status is DispatchStatus.NO_TASK
    assert result.dispatched_task is None


def test_task_queue_depth_uses_group_committed_offset() -> None:
    consumer = _FakeDepthConsumer(
        partitions=[0, 1],
        committed_offsets={0: 8, 1: 11},
        watermarks={0: (0, 15), 1: (0, 20)},
    )
    depth = KafkaTaskQueueDepth(
        bootstrap_servers="unused",
        topic="fetch_tasks",
        group_id="webone-fetcher-worker",
        consumer=consumer,
    )

    assert depth.pending_count() == 16

    depth.close()
    assert consumer.closed is True


def test_task_queue_depth_uses_low_watermark_for_new_group() -> None:
    consumer = _FakeDepthConsumer(
        partitions=[0],
        committed_offsets={0: -1001},
        watermarks={0: (5, 12)},
    )
    depth = KafkaTaskQueueDepth(
        bootstrap_servers="unused",
        topic="fetch_tasks",
        group_id="webone-fetcher-worker",
        consumer=consumer,
    )

    assert depth.pending_count() == 7


def consume_by_key(topic: str, expected_key: str) -> dict[str, object] | None:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"webone-test-{uuid.uuid4().hex}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    try:
        consumer.subscribe([topic])
        deadline = 20
        for _ in range(deadline):
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            key = message.key().decode("utf-8") if message.key() else None
            if key == expected_key:
                return json.loads(message.value().decode("utf-8"))
        return None
    except KafkaException as exc:  # pragma: no cover - depends on local Kafka service
        pytest.skip(f"Kafka is not available: {exc}")
    finally:
        consumer.close()


class _EmptyStore:
    def prepare_dispatch(self, dispatcher_id: str, task_id: str, dispatched_at: float):
        return None


class _OneTaskStore:
    def __init__(self, dispatched: DispatchedTask) -> None:
        self.dispatched = dispatched

    def prepare_dispatch(self, dispatcher_id: str, task_id: str, dispatched_at: float):
        return self.dispatched


class _FakeProducer:
    def produce(self, topic: str, key: bytes, value: bytes, on_delivery) -> None:
        on_delivery(None, _FakeProducedMessage(topic, 0, 7))

    def flush(self) -> None:
        return None


class _FailingProducer:
    def produce(self, topic: str, key: bytes, value: bytes, on_delivery) -> None:
        on_delivery(_FakeKafkaError("produce failed"), _FakeProducedMessage(topic, 0, -1))

    def flush(self) -> None:
        return None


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


class _FakeKafkaError:
    def __init__(self, message: str) -> None:
        self.message = message

    def __str__(self) -> str:
        return self.message


class _FakeTopicMetadata:
    def __init__(self, partitions: list[int]) -> None:
        self.partitions = {partition: object() for partition in partitions}
        self.error = None


class _FakeClusterMetadata:
    def __init__(self, topic: str, partitions: list[int]) -> None:
        self.topics = {topic: _FakeTopicMetadata(partitions)}


class _FakeDepthConsumer:
    def __init__(
        self,
        *,
        partitions: list[int],
        committed_offsets: dict[int, int],
        watermarks: dict[int, tuple[int, int]],
    ) -> None:
        self.partitions = partitions
        self.committed_offsets = committed_offsets
        self.watermarks = watermarks
        self.closed = False

    def list_topics(self, topic: str, timeout: float):
        return _FakeClusterMetadata(topic, self.partitions)

    def committed(self, partitions: list[TopicPartition], timeout: float):
        return [
            TopicPartition(item.topic, item.partition, self.committed_offsets[item.partition])
            for item in partitions
        ]

    def get_watermark_offsets(self, partition: TopicPartition, timeout: float):
        return self.watermarks[partition.partition]

    def close(self) -> None:
        self.closed = True
