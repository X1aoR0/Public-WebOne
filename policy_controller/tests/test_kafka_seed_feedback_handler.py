from __future__ import annotations

import json

from policy_controller.controller import PolicyController
from policy_controller.kafka.feedback_handler import KafkaFeedbackStatus
from policy_controller.kafka.seed_feedback_handler import (
    KafkaSeedFeedbackHandler,
    decode_seed_candidate_feedback,
    decode_seed_freshness_feedback,
)
from policy_controller.models import stable_url_hash
from tests.fakes import FakePolicyStore


def _candidate_json(url: str, link_count: int = 50, window_ms: int = 1000) -> bytes:
    return json.dumps(
        {
            "event_id": f"candidate:{window_ms}",
            "url_hash": stable_url_hash(url),
            "normalized_url": url,
            "domain": "example.com",
            "fetched_at": 2000.0,
            "link_count": link_count,
            "window_end_ms": window_ms,
            "source": "cleaner",
        }
    ).encode("utf-8")


def _freshness_json(url: str, window_ms: int = 2000) -> bytes:
    return json.dumps(
        {
            "event_id": f"freshness:{window_ms}",
            "url_hash": stable_url_hash(url),
            "normalized_url": url,
            "domain": "example.com",
            "fetched_at": 3000.0,
            "link_count": 100,
            "new_link_count": 40,
            "removed_link_count": 0,
            "stable_link_count": 60,
            "link_set_hash": "links",
            "window_end_ms": window_ms,
        }
    ).encode("utf-8")


def test_decode_seed_candidate_feedback() -> None:
    feedback = decode_seed_candidate_feedback(_candidate_json("https://example.com/news"))

    assert feedback.normalized_url == "https://example.com/news"
    assert feedback.link_count == 50
    assert feedback.source == "cleaner"


def test_decode_seed_freshness_feedback() -> None:
    feedback = decode_seed_freshness_feedback(_freshness_json("https://example.com/news"))

    assert feedback.link_count == 100
    assert feedback.new_link_count == 40
    assert feedback.window_end_ms == 2000


class _FakeMessage:
    def __init__(self, topic: str, value: bytes) -> None:
        self._topic = topic
        self._value = value

    def topic(self) -> str:
        return self._topic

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


def test_poll_once_registers_seed_candidate_and_commits() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0, min_seed_link_count=20)
    url = "https://example.com/news"
    consumer = _FakeConsumer([_FakeMessage("cleaner_seed_candidate", _candidate_json(url))])
    handler = KafkaSeedFeedbackHandler(controller, consumer=consumer)

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.HANDLED
    assert result.feedback_type == "seed_candidate"
    assert result.candidate_application is not None
    assert result.candidate_application.status == "registered"
    assert store.get_seed(stable_url_hash(url)) is not None
    assert consumer.subscribed == ["cleaner_seed_candidate", "cleaner_seed_freshness"]
    assert consumer.commits == 1


def test_poll_once_applies_seed_freshness_and_commits() -> None:
    store = FakePolicyStore()
    controller = PolicyController(store, cleaner_interval_seconds=3600.0)
    url = "https://example.com/news"
    seed = controller.register_seed(url, now=1000.0)
    consumer = _FakeConsumer([_FakeMessage("cleaner_seed_freshness", _freshness_json(url))])
    handler = KafkaSeedFeedbackHandler(controller, consumer=consumer)

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.HANDLED
    assert result.feedback_type == "seed_freshness"
    assert result.freshness_application is not None
    assert result.freshness_application.status == "applied"
    assert store.get_seed(seed.url_hash).last_feedback_window_end_ms == 2000
    assert consumer.commits == 1


def test_invalid_seed_feedback_does_not_commit() -> None:
    controller = PolicyController(FakePolicyStore())
    consumer = _FakeConsumer([_FakeMessage("cleaner_seed_candidate", b"{bad json")])
    handler = KafkaSeedFeedbackHandler(controller, consumer=consumer)

    result = handler.poll_once(timeout_seconds=0)

    assert result.status is KafkaFeedbackStatus.INVALID_MESSAGE
    assert consumer.commits == 0

