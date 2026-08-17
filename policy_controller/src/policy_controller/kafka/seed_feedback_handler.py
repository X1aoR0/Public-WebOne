"""Consume Cleaner seed feedback events into Policy Controller state."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaException

from policy_controller.controller import PolicyController, SeedCandidateApplication, SeedFreshnessApplication
from policy_controller.kafka.feedback_handler import KafkaFeedbackStatus
from policy_controller.models import SeedCandidateFeedback, SeedFreshnessFeedback


@dataclass(frozen=True)
class KafkaSeedFeedbackHandling:
    """一次 Cleaner seed feedback 消费处理结果。"""

    status: KafkaFeedbackStatus
    feedback_type: str | None = None
    candidate_application: SeedCandidateApplication | None = None
    freshness_application: SeedFreshnessApplication | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "feedback_type": self.feedback_type,
            "candidate_application": (
                {
                    "status": self.candidate_application.status,
                    "seed": (
                        self.candidate_application.seed.to_dict()
                        if self.candidate_application.seed is not None
                        else None
                    ),
                }
                if self.candidate_application is not None
                else None
            ),
            "freshness_application": (
                {
                    "status": self.freshness_application.status,
                    "link_change_rate": self.freshness_application.link_change_rate,
                    "interval_seconds": self.freshness_application.interval_seconds,
                    "seed": self.freshness_application.seed.to_dict(),
                }
                if self.freshness_application is not None
                else None
            ),
            "error": self.error,
        }


class KafkaSeedFeedbackHandler:
    """消费 Cleaner seed candidate/freshness feedback。"""

    def __init__(
        self,
        controller: PolicyController,
        *,
        bootstrap_servers: str = "localhost:9092",
        candidate_topic: str = "cleaner_seed_candidate",
        freshness_topic: str = "cleaner_seed_freshness",
        group_id: str = "webone-policy-controller-seed-feedback",
        auto_offset_reset: str = "latest",
        consumer: Consumer | None = None,
    ) -> None:
        self._controller = controller
        self._topics = [candidate_topic, freshness_topic]
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
                "enable.auto.commit": False,
                "client.id": "webone-policy-controller-seed-feedback",
            }
        )
        self._subscribed = False

    def handle_message(self, topic: str, raw_value: bytes | str) -> KafkaSeedFeedbackHandling:
        return self._apply_message(topic, raw_value)

    def poll_once(self, timeout_seconds: float = 1.0) -> KafkaSeedFeedbackHandling:
        if not self._subscribed:
            self._consumer.subscribe(self._topics)
            self._subscribed = True

        message = self._consumer.poll(timeout_seconds)
        if message is None:
            return KafkaSeedFeedbackHandling(status=KafkaFeedbackStatus.NO_MESSAGE)
        if message.error():
            return KafkaSeedFeedbackHandling(status=KafkaFeedbackStatus.CONSUME_FAILED, error=str(message.error()))

        topic = message.topic()
        handled = self._apply_message(topic, message.value())
        if handled.status is KafkaFeedbackStatus.HANDLED:
            try:
                self._consumer.commit(message=message, asynchronous=False)
            except KafkaException as exc:
                return KafkaSeedFeedbackHandling(status=KafkaFeedbackStatus.CONSUME_FAILED, error=str(exc))
        return handled

    def _apply_message(self, topic: str, raw_value: bytes | str) -> KafkaSeedFeedbackHandling:
        try:
            if topic == self._topics[0]:
                feedback = decode_seed_candidate_feedback(raw_value)
                application = self._controller.apply_seed_candidate(feedback)
                return KafkaSeedFeedbackHandling(
                    status=KafkaFeedbackStatus.HANDLED,
                    feedback_type="seed_candidate",
                    candidate_application=application,
                )
            if topic == self._topics[1]:
                feedback = decode_seed_freshness_feedback(raw_value)
                application = self._controller.apply_seed_freshness(feedback)
                return KafkaSeedFeedbackHandling(
                    status=KafkaFeedbackStatus.HANDLED,
                    feedback_type="seed_freshness",
                    freshness_application=application,
                )
            return KafkaSeedFeedbackHandling(
                status=KafkaFeedbackStatus.INVALID_MESSAGE,
                error=f"unexpected seed feedback topic: {topic}",
            )
        except (TypeError, ValueError, KeyError) as exc:
            return KafkaSeedFeedbackHandling(status=KafkaFeedbackStatus.INVALID_MESSAGE, error=str(exc))
        except Exception as exc:
            return KafkaSeedFeedbackHandling(
                status=KafkaFeedbackStatus.CONSUME_FAILED,
                error=f"failed to update seed policy: {exc}",
            )

    def close(self) -> None:
        self._consumer.close()


def decode_seed_candidate_feedback(raw_value: bytes | str) -> SeedCandidateFeedback:
    payload = _decode_object(raw_value)
    return SeedCandidateFeedback(
        event_id=_required_str(payload, "event_id"),
        url_hash=_required_str(payload, "url_hash"),
        normalized_url=_required_str(payload, "normalized_url"),
        domain=_required_str(payload, "domain"),
        fetched_at=_required_number(payload, "fetched_at"),
        link_count=_required_int(payload, "link_count"),
        window_end_ms=_required_int(payload, "window_end_ms"),
        source=_optional_str(payload, "source") or "cleaner",
    )


def decode_seed_freshness_feedback(raw_value: bytes | str) -> SeedFreshnessFeedback:
    payload = _decode_object(raw_value)
    return SeedFreshnessFeedback(
        event_id=_required_str(payload, "event_id"),
        url_hash=_required_str(payload, "url_hash"),
        normalized_url=_required_str(payload, "normalized_url"),
        domain=_required_str(payload, "domain"),
        fetched_at=_required_number(payload, "fetched_at"),
        link_count=_required_int(payload, "link_count"),
        new_link_count=_required_int(payload, "new_link_count"),
        removed_link_count=_required_int(payload, "removed_link_count"),
        stable_link_count=_required_int(payload, "stable_link_count"),
        link_set_hash=_required_str(payload, "link_set_hash"),
        window_end_ms=_required_int(payload, "window_end_ms"),
    )


def _decode_object(raw_value: bytes | str) -> dict[str, Any]:
    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8")
    payload = json.loads(raw_value)
    if not isinstance(payload, dict):
        raise ValueError("seed feedback must be a JSON object")
    return payload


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


def _required_int(payload: dict[str, Any], key: str) -> int:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{key} must be an integer")
    return value
