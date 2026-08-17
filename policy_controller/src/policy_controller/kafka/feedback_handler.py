"""Consume Flink domain_feedback events into Policy Controller state."""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from confluent_kafka import Consumer, KafkaException

from policy_controller.controller import DomainPolicyApplication, PolicyController
from policy_controller.redis_writer import FrontierRedisWriter, RedisDomainPolicyWrite
from policy_controller.models import DomainQualityFeedback


class KafkaFeedbackStatus(StrEnum):
    """消费 Kafka domain_feedback 后的处理状态。"""

    HANDLED = "handled"
    NO_MESSAGE = "no_message"
    INVALID_MESSAGE = "invalid_message"
    CONSUME_FAILED = "consume_failed"


@dataclass(frozen=True)
class KafkaFeedbackHandling:
    """一次 domain_feedback 消费后的结构化结果。"""

    status: KafkaFeedbackStatus
    application: DomainPolicyApplication | None = None
    redis_updated: RedisDomainPolicyWrite | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "application": (
                {
                    "status": self.application.status,
                    "policy": self.application.policy.to_dict(),
                }
                if self.application is not None
                else None
            ),
            "redis_updated": (
                {
                    "status": self.redis_updated.status,
                    "policy": self.redis_updated.policy.to_dict(),
                }
                if self.redis_updated is not None
                else None
            ),
            "error": self.error,
        }


class KafkaDomainFeedbackHandler:
    """消费 Flink domain_feedback，更新 policy，并可同步到 Frontier。"""

    def __init__(
        self,
        controller: PolicyController,
        *,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "domain_feedback",
        group_id: str = "webone-policy-controller-feedback",
        auto_offset_reset: str = "latest",
        consumer: Consumer | None = None,
        redis_writer: FrontierRedisWriter | None = None,
    ) -> None:
        self._controller = controller
        self._topic = topic
        self._redis_writer = redis_writer
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
                "enable.auto.commit": False,
                "client.id": "webone-policy-controller-feedback",
            }
        )
        self._subscribed = False

    def handle_message(self, raw_value: bytes | str) -> KafkaFeedbackHandling:
        """处理一条 domain_feedback 消息内容。"""

        handled = self._apply_message(raw_value)
        return self._sync_best_effort(handled)

    def _apply_message(self, raw_value: bytes | str) -> KafkaFeedbackHandling:
        """解析反馈并提交 policy；此阶段不写 Frontier Redis。"""

        try:
            feedback = decode_domain_feedback(raw_value)
        except (TypeError, ValueError, KeyError) as exc:
            return KafkaFeedbackHandling(status=KafkaFeedbackStatus.INVALID_MESSAGE, error=str(exc))

        try:
            application = self._controller.apply_domain_feedback(feedback)
        except Exception as exc:
            return KafkaFeedbackHandling(
                status=KafkaFeedbackStatus.CONSUME_FAILED,
                error=f"failed to update policy: {exc}",
            )
        return KafkaFeedbackHandling(
            status=KafkaFeedbackStatus.HANDLED,
            application=application,
        )

    def poll_once(self, timeout_seconds: float = 1.0) -> KafkaFeedbackHandling:
        """从 Kafka 拉取一条 domain_feedback 消息并处理。"""

        if not self._subscribed:
            self._consumer.subscribe([self._topic])
            self._subscribed = True

        message = self._consumer.poll(timeout_seconds)
        if message is None:
            return KafkaFeedbackHandling(status=KafkaFeedbackStatus.NO_MESSAGE)
        if message.error():
            return KafkaFeedbackHandling(status=KafkaFeedbackStatus.CONSUME_FAILED, error=str(message.error()))

        handled = self._apply_message(message.value())
        if handled.status is KafkaFeedbackStatus.HANDLED:
            try:
                self._consumer.commit(message=message, asynchronous=False)
            except KafkaException as exc:
                return KafkaFeedbackHandling(status=KafkaFeedbackStatus.CONSUME_FAILED, error=str(exc))
            return self._sync_best_effort(handled)
        return handled

    def _sync_best_effort(self, handled: KafkaFeedbackHandling) -> KafkaFeedbackHandling:
        """把新 policy 写入 Redis；失败不回滚 DB，也不影响 Kafka offset。"""

        application = handled.application
        if (
            handled.status is not KafkaFeedbackStatus.HANDLED
            or application is None
            or application.status != "applied"
            or self._redis_writer is None
        ):
            return handled
        try:
            redis_updated = self._redis_writer.sync_domain_policy(application.policy)
        except Exception as exc:
            return KafkaFeedbackHandling(
                status=KafkaFeedbackStatus.HANDLED,
                application=application,
                error=f"failed to sync policy to frontier: {exc}",
            )
        return KafkaFeedbackHandling(
            status=KafkaFeedbackStatus.HANDLED,
            application=application,
            redis_updated=redis_updated,
        )

    def close(self) -> None:
        """关闭 Kafka consumer。"""

        self._consumer.close()


def decode_domain_feedback(raw_value: bytes | str) -> DomainQualityFeedback:
    """把 Flink domain_feedback topic 中的 JSON 消息解析成 DomainQualityFeedback。"""

    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8")
    payload = json.loads(raw_value)
    if not isinstance(payload, dict):
        raise ValueError("domain feedback must be a JSON object")

    metrics = payload.get("metrics")
    if metrics is not None and not isinstance(metrics, dict):
        raise ValueError("metrics must be an object")

    window_end_ms = _required_int_alias(payload, "window_end_ms", "source_window_end_ms")
    source = _optional_str(payload, "source") or "flink"
    window_start_ms = _optional_int(payload, "window_start_ms")
    if window_start_ms is None and metrics is not None:
        window_start_ms = _optional_int(metrics, "window_start")
    suggested_multiplier = _optional_number(payload, "suggested_qps_multiplier")
    quality_factor = _optional_number(payload, "quality_factor")
    if source == "cleaner":
        if quality_factor is None and suggested_multiplier is None:
            raise ValueError("cleaner domain feedback requires quality_factor")
    elif suggested_multiplier is None:
        raise ValueError("flink domain feedback requires suggested_qps_multiplier")

    return DomainQualityFeedback(
        event_id=_optional_str(payload, "event_id") or f"domain-feedback:{_required_str(payload, 'domain')}:{window_end_ms}",
        domain=_required_str(payload, "domain"),
        window_start_ms=window_start_ms or 0,
        window_end_ms=window_end_ms,
        suggested_qps_multiplier=suggested_multiplier,
        quality_factor=quality_factor,
        feedback_type=_optional_str(payload, "feedback_type"),
        sampled_review_count=_optional_int(payload, "sampled_review_count"),
        accepted_count=_optional_int(payload, "accepted_count"),
        rejected_count=_optional_int(payload, "rejected_count"),
        training_yield_rate=_optional_number(payload, "training_yield_rate"),
        failure_rate=_failure_rate(metrics),
        clean_rate=_optional_number(payload, "clean_rate"),
        duplicate_rate=_optional_number(payload, "duplicate_rate"),
        success_rate=_optional_metric_number(payload, metrics, "success_rate"),
        rate_limited_rate=_optional_metric_number(payload, metrics, "rate_limited_rate"),
        source=source,
    )


def _failure_rate(metrics: dict[str, Any] | None) -> float:
    if metrics is None:
        return 0.0
    success_rate = _optional_number(metrics, "success_rate")
    if success_rate is None:
        return 0.0
    return max(0.0, min(1.0, 1.0 - success_rate))


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _optional_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


def _required_number(payload: dict[str, Any], key: str) -> float:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{key} must be a number")
    return float(value)


def _optional_number(payload: dict[str, Any], key: str) -> float | None:
    value = payload.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{key} must be a number")
    return float(value)


def _optional_metric_number(
    payload: dict[str, Any],
    metrics: dict[str, Any] | None,
    key: str,
) -> float | None:
    if key in payload:
        return _optional_number(payload, key)
    if metrics is None:
        return None
    return _optional_number(metrics, key)


def _required_int_alias(payload: dict[str, Any], primary: str, fallback: str) -> int:
    value = payload.get(primary, payload.get(fallback))
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{primary} must be an integer")
    return value


def _optional_int(payload: dict[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{key} must be an integer")
    return value
