from __future__ import annotations

import pytest

from frontier.models import FrontierTask, URLTaskStatus


def make_task() -> FrontierTask:
    return FrontierTask(
        original_url="https://Example.com/a",
        normalized_url="https://example.com/a",
        url_hash="hash-1",
        domain="example.com",
        next_fetch_at=123.0,
    )


def test_transition_to_dispatched_requires_ready_task() -> None:
    delayed = make_task().transition_to_delayed(next_fetch_at=456.0)

    with pytest.raises(ValueError, match="cannot dispatch task from delayed"):
        delayed.transition_to_dispatched("dispatcher-1", "task-1", 123.0)


def test_transition_to_ready_clears_dispatch_fields_and_updates_retry_count() -> None:
    dispatched = make_task().transition_to_dispatched("dispatcher-1", "task-1", 123.0)

    ready = dispatched.transition_to_ready(retry_count=2)

    assert ready.status is URLTaskStatus.READY
    assert ready.retry_count == 2
    assert ready.dispatcher_id is None
    assert ready.task_id is None
    assert ready.dispatched_at is None


def test_transition_to_delayed_records_schedule_and_clears_dispatch() -> None:
    dispatched = make_task().transition_to_dispatched("dispatcher-1", "task-1", 123.0)

    delayed = dispatched.transition_to_delayed(
        next_fetch_at=456.0,
        last_fetch_at=234.0,
    )

    assert delayed.status is URLTaskStatus.DELAYED
    assert delayed.next_fetch_at == 456.0
    assert delayed.last_fetch_at == 234.0
    assert delayed.dispatcher_id is None
    assert delayed.task_id is None
    assert delayed.dispatched_at is None


def test_transition_to_done_requires_dispatched_task() -> None:
    with pytest.raises(ValueError, match="cannot complete task from ready"):
        make_task().transition_to_done()


def test_transition_to_dead_records_reason_and_clears_dispatch() -> None:
    dispatched = make_task().transition_to_dispatched("dispatcher-1", "task-1", 123.0)

    dead = dispatched.transition_to_dead("http_410", retry_count=3)

    assert dead.status is URLTaskStatus.DEAD
    assert dead.last_error == "http_410"
    assert dead.retry_count == 3
    assert dead.dispatcher_id is None
    assert dead.task_id is None
    assert dead.dispatched_at is None
