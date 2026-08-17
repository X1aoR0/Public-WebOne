from __future__ import annotations

import json

import pytest

from policy_controller.controller import PolicyController
from policy_controller.kafka.feedback_handler import (
    KafkaDomainFeedbackHandler,
    KafkaFeedbackStatus,
    decode_domain_feedback,
)
from policy_controller.models import DomainPolicy
from tests.fakes import FakePolicyStore


def _feedback_json(domain: str, multiplier: float, window_ms: int, success_rate: float = 0.75) -> bytes:
    return json.dumps(
        {
            "domain": domain,
            "health_state": "degraded",
            "suggested_qps_multiplier": multiplier,
            "reason": "high_timeout_rate",
            "source_window_end_ms": window_ms,
            "metrics": {
                "window_start": window_ms - 60000,
                "success_rate": success_rate,
                "rate_limited_rate": 0.01,
            },
        }
    ).encode("utf-8")


def _quality_feedback_json(domain: str, quality_factor: float, window_ms: int) -> bytes:
    return json.dumps(
        {
            "event_id": f"cleaner-domain:{domain}:{window_ms}",
            "feedback_type": "quality_base_qps",
            "source": "cleaner",
            "domain": domain,
            "window_start_ms": window_ms - 3600000,
            "window_end_ms": window_ms,
            "sampled_review_count": 100,
            "accepted_count": 35,
            "rejected_count": 65,
            "training_yield_rate": 0.35,
            "quality_factor": quality_factor,
        }
    ).encode("utf-8")


def test_decode_domain_feedback_parses_flink_payload() -> None:
    feedback = decode_domain_feedback(_feedback_json("a.com", 0.25, 1000, success_rate=0.6))

    assert feedback.domain == "a.com"
    assert feedback.suggested_qps_multiplier == pytest.approx(0.25)
    assert feedback.window_end_ms == 1000
    assert feedback.window_start_ms == -59000
    assert feedback.failure_rate == pytest.approx(0.4)
    assert feedback.success_rate == pytest.approx(0.6)
    assert feedback.source == "flink"


def test_decode_domain_feedback_parses_cleaner_quality_payload() -> None:
    feedback = decode_domain_feedback(_quality_feedback_json("a.com", 0.25, 2000))

    assert feedback.domain == "a.com"
    assert feedback.source == "cleaner"
    assert feedback.feedback_type == "quality_base_qps"
    assert feedback.quality_factor == pytest.approx(0.25)
    assert feedback.suggested_qps_multiplier is None
    assert feedback.sampled_review_count == 100
    assert feedback.training_yield_rate == pytest.approx(0.35)


def test_decode_domain_feedback_rejects_missing_domain() -> None:
    with pytest.raises(ValueError, match="domain"):
        decode_domain_feedback(json.dumps({"suggested_qps_multiplier": 0.1, "source_window_end_ms": 1}))


def test_decode_domain_feedback_rejects_non_numeric_multiplier() -> None:
    with pytest.raises(ValueError, match="suggested_qps_multiplier"):
        decode_domain_feedback(
            json.dumps({"domain": "a.com", "suggested_qps_multiplier": "x", "source_window_end_ms": 1})
        )


class _FakeMessage:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def value(self) -> bytes:
        return self._value

    def error(self):
        return None


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage | None]) -> None:
        self._messages = list(messages)
        self.subscribed: list[str] | None = None
        self.commits = 0
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def poll(self, timeout_seconds: float):
        if not self._messages:
            return None
        return self._messages.pop(0)

    def commit(self, message, asynchronous: bool) -> None:
        self.commits += 1

    def close(self) -> None:
        self.closed = True


class _FakeRedisWriter:
    def __init__(self) -> None:
        self.policies: list[DomainPolicy] = []

    def sync_domain_policy(self, policy: DomainPolicy):
        self.policies.append(policy)
        return {"status": "applied", "policy": policy}


class _FailOnceRedisWriter(_FakeRedisWriter):
    def sync_domain_policy(self, policy: DomainPolicy):
        self.policies.append(policy)
        if len(self.policies) == 1:
            raise RuntimeError("redis unavailable")
        return {"status": "applied", "policy": policy}


def test_poll_once_updates_policy_syncs_and_commits() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)
    redis_writer = _FakeRedisWriter()
    consumer = _FakeConsumer([_FakeMessage(_feedback_json("a.com", 0.25, 1000, success_rate=0.6))])
    handler = KafkaDomainFeedbackHandler(
        controller,
        topic="domain_feedback",
        consumer=consumer,
        redis_writer=redis_writer,  # type: ignore[arg-type]
    )

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.HANDLED
    assert result.application is not None
    assert result.application.status == "applied"
    assert result.application.policy.effective_qps == pytest.approx(2.5)
    assert result.application.policy.qps_multiplier == pytest.approx(0.25)
    assert redis_writer.policies == [result.application.policy]
    assert consumer.subscribed == ["domain_feedback"]
    assert consumer.commits == 1


def test_cleaner_and_flink_feedback_preserve_each_others_signals() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)
    redis_writer = _FakeRedisWriter()
    consumer = _FakeConsumer(
        [
            _FakeMessage(_quality_feedback_json("a.com", 0.5, 1000)),
            _FakeMessage(_feedback_json("a.com", 0.25, 2000, success_rate=0.6)),
        ]
    )
    handler = KafkaDomainFeedbackHandler(
        controller,
        topic="domain_feedback",
        consumer=consumer,
        redis_writer=redis_writer,  # type: ignore[arg-type]
    )

    quality = handler.poll_once(timeout_seconds=0)
    transport = handler.poll_once(timeout_seconds=0)

    assert quality.application is not None
    assert quality.application.policy.base_qps == pytest.approx(5.0)
    assert quality.application.policy.qps_multiplier == pytest.approx(1.0)
    assert transport.application is not None
    assert transport.application.policy.base_qps == pytest.approx(5.0)
    assert transport.application.policy.qps_multiplier == pytest.approx(0.25)
    assert transport.application.policy.effective_qps == pytest.approx(1.25)
    assert consumer.commits == 2


def test_redis_failure_does_not_block_commit_and_next_window_retries_sync() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)
    redis_writer = _FailOnceRedisWriter()
    consumer = _FakeConsumer(
        [
            _FakeMessage(_feedback_json("a.com", 0.5, 1000)),
            _FakeMessage(_feedback_json("a.com", 0.25, 2000)),
        ]
    )
    handler = KafkaDomainFeedbackHandler(
        controller,
        topic="domain_feedback",
        consumer=consumer,
        redis_writer=redis_writer,  # type: ignore[arg-type]
    )

    first = handler.poll_once(timeout_seconds=0)
    second = handler.poll_once(timeout_seconds=0)

    assert first.status is KafkaFeedbackStatus.HANDLED
    assert first.redis_updated is None
    assert first.error == "failed to sync policy to frontier: redis unavailable"
    assert second.status is KafkaFeedbackStatus.HANDLED
    assert second.redis_updated is not None
    assert second.error is None
    assert [policy.last_transport_feedback_window_end_ms for policy in redis_writer.policies] == [1000, 2000]
    assert consumer.commits == 2


def test_poll_once_skips_stale_window_without_sync() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store)
    redis_writer = _FakeRedisWriter()
    consumer = _FakeConsumer(
        [
            _FakeMessage(_feedback_json("a.com", 1.0, 2000)),
            _FakeMessage(_feedback_json("a.com", 0.1, 1000)),
        ]
    )
    handler = KafkaDomainFeedbackHandler(
        controller,
        topic="domain_feedback",
        consumer=consumer,
        redis_writer=redis_writer,  # type: ignore[arg-type]
    )

    first = handler.poll_once(timeout_seconds=0)
    second = handler.poll_once(timeout_seconds=0)

    assert first.application is not None
    assert first.application.status == "applied"
    assert second.status is KafkaFeedbackStatus.HANDLED
    assert second.application is not None
    assert second.application.status == "skipped_stale"
    assert len(redis_writer.policies) == 1
    assert consumer.commits == 2


def test_poll_once_reports_invalid_message_without_commit() -> None:
    controller = PolicyController(FakePolicyStore())
    consumer = _FakeConsumer([_FakeMessage(b"{bad json")])
    handler = KafkaDomainFeedbackHandler(controller, topic="domain_feedback", consumer=consumer)

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.INVALID_MESSAGE
    assert consumer.commits == 0


def test_poll_once_returns_no_message_without_commit() -> None:
    controller = PolicyController(FakePolicyStore())
    consumer = _FakeConsumer([None])
    handler = KafkaDomainFeedbackHandler(controller, topic="domain_feedback", consumer=consumer)

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.NO_MESSAGE
    assert consumer.commits == 0
