from __future__ import annotations

import json

from frontier.kafka.dispatcher import DispatchStatus, KafkaDispatchResult
from frontier.kafka.result_handler import KafkaResultHandling, KafkaResultStatus
from frontier.models import DomainWakeResult, FrontierTask, PromotionResult, ReclaimResult
from frontier.observability import (
    consume_result_loop_iteration,
    dispatch_loop_iteration,
    frontier_worker_loop_failed,
    promote_due_loop_iteration,
    reclaim_loop_iteration,
    wake_domain_loop_iteration,
)
from frontier.observability.structured_log import emit_event


def test_emit_event_writes_jsonl(monkeypatch, tmp_path) -> None:
    log_path = tmp_path / "frontier.jsonl"
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_PATH", str(log_path))

    emit_event(
        "dispatch_task",
        trace_id="task-1",
        url_hash="hash-1",
        domain="example.com",
        kafka_topic="fetch_tasks",
        attrs={"dispatcher_id": "dispatcher-1"},
    )

    payload = json.loads(log_path.read_text(encoding="utf-8"))
    assert payload["service"] == "frontier"
    assert payload["event"] == "dispatch_task"
    assert payload["trace_id"] == "task-1"
    assert payload["url_hash"] == "hash-1"
    assert payload["domain"] == "example.com"
    assert payload["kafka_topic"] == "fetch_tasks"
    assert payload["attrs"] == {"dispatcher_id": "dispatcher-1"}


def test_emit_event_can_be_disabled(monkeypatch, tmp_path) -> None:
    log_path = tmp_path / "frontier.jsonl"
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_PATH", str(log_path))
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_DISABLED", "1")

    emit_event("dispatch_task")

    assert not log_path.exists()


def test_loop_iteration_events_write_structured_logs(monkeypatch, tmp_path) -> None:
    log_path = tmp_path / "frontier.jsonl"
    monkeypatch.setenv("WEBONE_FRONTIER_LOG_PATH", str(log_path))
    task = FrontierTask(
        original_url="https://example.com/a",
        normalized_url="https://example.com/a",
        url_hash="hash-a",
        domain="example.com",
    )

    promote_due_loop_iteration(PromotionResult(promoted_tasks=[task]), iteration=1)
    wake_domain_loop_iteration(DomainWakeResult(woken_domains=["example.com"]), iteration=2)
    dispatch_loop_iteration(
        KafkaDispatchResult(status=DispatchStatus.NO_TASK),
        dispatcher_id="dispatcher-1",
        iteration=3,
    )
    consume_result_loop_iteration(
        KafkaResultHandling(status=KafkaResultStatus.NO_MESSAGE),
        iteration=4,
    )
    reclaim_loop_iteration(ReclaimResult(reclaimed_tasks=[task]), iteration=5)
    frontier_worker_loop_failed("dispatch-loop", 1, None)

    payloads = [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [payload["event"] for payload in payloads] == [
        "promote_due_loop_iteration",
        "wake_domain_loop_iteration",
        "dispatch_loop_iteration",
        "consume_result_loop_iteration",
        "reclaim_loop_iteration",
        "frontier_worker_loop_failed",
    ]
    assert payloads[0]["attrs"]["iteration"] == 1
    assert payloads[0]["attrs"]["promoted_count"] == 1
    assert payloads[1]["attrs"]["woken_domains"] == ["example.com"]
    assert payloads[2]["attrs"]["status"] == "no_task"
    assert payloads[3]["attrs"]["status"] == "no_message"
    assert payloads[4]["attrs"]["reclaimed_count"] == 1
    assert payloads[5]["attrs"]["loop"] == "dispatch-loop"
