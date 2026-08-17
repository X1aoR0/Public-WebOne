"""Handle Kafka crawl_results messages and update Frontier state."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any

from confluent_kafka import Consumer, KafkaException

from frontier.models import CrawlResult, ResultHandling
from frontier import observability as events
from frontier.scheduler import FrontierScheduler


class KafkaResultStatus(StrEnum):
    """消费 Kafka crawl_results 后的处理状态。"""

    HANDLED = "handled"
    NO_MESSAGE = "no_message"
    INVALID_MESSAGE = "invalid_message"
    CONSUME_FAILED = "consume_failed"


@dataclass(frozen=True)
class KafkaResultHandling:
    """一次 Kafka crawl_results 消费后的结构化结果。"""

    status: KafkaResultStatus
    handling: ResultHandling | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


class KafkaResultHandler:
    """消费 Kafka crawl_results，并把结果回写给 FrontierScheduler。"""

    def __init__(
        self,
        scheduler: FrontierScheduler,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "crawl_results",
        group_id: str = "webone-frontier-result-handler",
        auto_offset_reset: str = "earliest",
        consumer: Consumer | None = None,
    ) -> None:
        self._scheduler = scheduler
        self._topic = topic
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
                # 处理成功后再提交 offset，避免 Frontier 状态未更新时丢消息。
                "enable.auto.commit": False,
                "client.id": "webone-frontier-result-handler",
            }
        )
        self._subscribed = False
    
    def handle_message(self, raw_value: bytes | str) -> KafkaResultHandling:
        """处理一条 crawl_results 消息内容。"""
        try:
            result = decode_crawl_result(raw_value)
        except (TypeError, ValueError, KeyError) as exc:
            events.crawl_result_invalid(self._topic, str(exc))
            return KafkaResultHandling(status=KafkaResultStatus.INVALID_MESSAGE, error=str(exc))

        handling = self._scheduler.record_result(result)
        events.crawl_result_handled(self._topic, result, handling)
        return KafkaResultHandling(status=KafkaResultStatus.HANDLED, handling=handling)

    def poll_once(self, timeout_seconds: float = 1.0) -> KafkaResultHandling:
        """从 Kafka 拉取一条 crawl_results 消息并处理。"""
        if not self._subscribed:
            self._consumer.subscribe([self._topic])
            self._subscribed = True

        message = self._consumer.poll(timeout_seconds)
        if message is None:
            events.crawl_result_no_message(self._topic, timeout_seconds)
            return KafkaResultHandling(status=KafkaResultStatus.NO_MESSAGE)
        if message.error():
            error = str(message.error())
            events.crawl_result_consume_failed(self._topic, error)
            return KafkaResultHandling(status=KafkaResultStatus.CONSUME_FAILED, error=error)

        handled = self.handle_message(message.value())
        if handled.status in {KafkaResultStatus.HANDLED, KafkaResultStatus.INVALID_MESSAGE}:
            try:
                # HANDLED 正常确认；INVALID_MESSAGE 属于不可恢复毒消息，记录后跳过。
                self._consumer.commit(message=message, asynchronous=False)
            except KafkaException as exc:
                events.crawl_result_commit_failed(self._topic, str(exc))
                return KafkaResultHandling(status=KafkaResultStatus.CONSUME_FAILED, error=str(exc))
        return handled

    def close(self) -> None:
        """关闭 Kafka consumer。"""
        self._consumer.close()


def decode_crawl_result(raw_value: bytes | str) -> CrawlResult:
    """把 crawl_results topic 中的 JSON 消息解析成 CrawlResult。"""
    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8")
    payload = json.loads(raw_value)
    if not isinstance(payload, dict):
        raise ValueError("crawl result must be a JSON object")

    return CrawlResult(
        # url_hash 定位 URL，task_id 定位本次派发实例，这两个字段必须存在。
        url_hash=_required_str(payload, "url_hash"),
        task_id=_required_str(payload, "task_id"),
        # 剩下都是可选字段
        status_code=_optional_int(payload, "status_code"),
        error_type=_optional_str(payload, "error_type"),
        final_url=_optional_str(payload, "final_url"),
        body_path=_optional_str(payload, "body_path"),
        metadata_path=_optional_str(payload, "metadata_path"),
        body_sha256=_optional_str(payload, "body_sha256"),
        body_bytes=_optional_int(payload, "body_bytes") or 0,
        elapsed_ms=_optional_int(payload, "elapsed_ms") or 0,
        links=_optional_str_list(payload, "links"),
        fetched_at=_optional_str(payload, "fetched_at"),
    )


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload[key]
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} must be a non-empty string")
    return value

# 可选字段可以返回None，但是不能对不上
def _optional_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


def _optional_int(payload: dict[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int):
        raise ValueError(f"{key} must be an integer")
    return value


def _optional_str_list(payload: dict[str, Any], key: str) -> list[str]:
    value = payload.get(key)
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ValueError(f"{key} must be a list of strings")
    return value
