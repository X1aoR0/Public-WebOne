"""Dispatch Frontier tasks to Kafka fetch_tasks."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from frontier.models import DispatchedTask
from frontier import observability as events
from frontier.scheduler import FrontierScheduler


class DispatchStatus(StrEnum):
    """Frontier Dispatcher 发布任务到 Kafka 后的结果。"""

    DISPATCHED = "dispatched"
    NO_TASK = "no_task"
    # 任务已经 prepare_dispatch，但 Kafka produce 失败；Dispatcher 会按 task_id 释放回 READY。
    PRODUCE_FAILED = "produce_failed"


@dataclass(frozen=True)
class KafkaDispatchResult:
    """一次 Kafka dispatch 的结构化结果。"""

    status: DispatchStatus
    dispatched_task: DispatchedTask | None = None
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


class KafkaTaskDispatcher:
    """把 Frontier READY task 派发到 Kafka fetch_tasks 的同步 dispatcher。"""

    def __init__(
        self,
        scheduler: FrontierScheduler,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "fetch_tasks",
        producer: Producer | None = None,
    ) -> None:
        self._scheduler = scheduler
        self._topic = topic
        self._producer = producer or Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "webone-frontier-dispatcher",
            }
        )

    def dispatch_one(self, dispatcher_id: str) -> KafkaDispatchResult:
        """从 Frontier 准备一条任务并同步发布到 Kafka。"""
        dispatched = self._scheduler.prepare_dispatch(dispatcher_id)
        if dispatched is None:
            events.dispatch_no_task(self._topic, dispatcher_id)
            return KafkaDispatchResult(status=DispatchStatus.NO_TASK)
        payload = encode_dispatched_task(dispatched)
        try:
            metadata = self._produce_sync(
                key=dispatched.task.url_hash,
                value=payload,
            )
        except KafkaException as exc:
            events.dispatch_failed(dispatched, self._topic, dispatcher_id, str(exc))
            released_task = self._scheduler.release_dispatch(
                dispatched.task.url_hash,
                dispatched.task_id,
                reason=str(exc),
            )
            released = (
                DispatchedTask(
                    task=released_task,
                    task_id=dispatched.task_id,
                    dispatcher_id=dispatcher_id,
                    dispatched_at=dispatched.dispatched_at,
                )
                if released_task is not None
                else dispatched
            )
            return KafkaDispatchResult(
                status=DispatchStatus.PRODUCE_FAILED,
                dispatched_task=released,
                topic=self._topic,
                error=str(exc),
            )

        events.dispatch_task(dispatched, metadata, dispatcher_id)
        return KafkaDispatchResult(
            status=DispatchStatus.DISPATCHED,
            dispatched_task=dispatched,
            topic=metadata.topic(),
            partition=metadata.partition(),
            offset=metadata.offset(),
        )

    def _produce_sync(self, key: str, value: str):
        delivery: dict[str, Any] = {}

        def on_delivery(error, message) -> None:
            delivery["error"] = error
            delivery["message"] = message

        self._producer.produce(
            self._topic,
            key=key.encode("utf-8"),
            value=value.encode("utf-8"),
            on_delivery=on_delivery,
        )
        self._producer.flush()

        if delivery.get("error") is not None:
            raise KafkaException(delivery["error"])
        return delivery["message"]


class KafkaTaskQueueDepth:
    """按固定 Fetcher consumer group 计算 fetch_tasks 未消费数量。"""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        consumer: Consumer | None = None,
    ) -> None:
        self._topic = topic
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "enable.auto.commit": False,
                "client.id": "webone-frontier-queue-depth",
            }
        )

    def pending_count(self) -> int:
        """返回各 partition 的 high watermark 与 group committed offset 之差。"""

        metadata = self._consumer.list_topics(self._topic, timeout=5)
        topic_metadata = metadata.topics.get(self._topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"cannot read Kafka topic metadata: {self._topic}")

        partitions = [
            TopicPartition(self._topic, partition)
            for partition in sorted(topic_metadata.partitions)
        ]
        committed = self._consumer.committed(partitions, timeout=5)
        pending = 0
        for partition, group_position in zip(partitions, committed, strict=True):
            low, high = self._consumer.get_watermark_offsets(partition, timeout=5)
            offset = group_position.offset
            # 新 group、topic 重建或 offset 越界时，从当前保留消息的起点计算。
            if offset < low or offset > high:
                offset = low
            pending += high - offset
        return pending

    def close(self) -> None:
        self._consumer.close()


def encode_dispatched_task(dispatched: DispatchedTask) -> str:
    """把 DispatchedTask 编码成 fetch_tasks topic 的 JSON 消息。"""
    task = dispatched.task
    payload = {
        "url_hash": task.url_hash,
        # task_id 标识本次派发实例，Fetcher 需要原样带回 crawl_results。
        "task_id": dispatched.task_id,
        # Fetcher 只需要知道要抓取哪个 URL；URL 是否 normalized 是 Frontier 内部决策。
        "url": task.normalized_url,
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True)
