from __future__ import annotations

import uuid

import pytest

from frontier.models import CrawlResult, FrontierTask, ResultStatus, URLSubmitStatus, URLTaskStatus
import frontier.scheduler as scheduler_module
from frontier.scheduler import FrontierScheduler, HostScopePolicy
from frontier.store.redis import RedisFrontierStore


@pytest.fixture()
def redis_store() -> RedisFrontierStore:
    store = RedisFrontierStore(namespace=f"webone:test:{uuid.uuid4().hex}")
    try:
        store.ping()
    except Exception as exc:  # pragma: no cover - depends on local Redis service
        pytest.skip(f"Redis is not available: {exc}")
    yield store
    store.clear_namespace()


def test_submit_enqueues_normalized_url_as_ready(redis_store: RedisFrontierStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(scheduler_module.time, "time", lambda: 100.0)
    scheduler = FrontierScheduler(store=redis_store)

    result = scheduler.submit("https://Example.com/a?id=1&utm_source=x#top")

    assert result.status is URLSubmitStatus.READY
    assert result.task is not None
    assert result.task.original_url == "https://Example.com/a?id=1&utm_source=x#top"
    assert result.task.normalized_url == "https://example.com/a?id=1"
    assert result.task.domain == "example.com"
    assert result.task.next_fetch_at == 100.0
    assert result.task.last_fetch_at is None
    assert result.task.status is URLTaskStatus.READY


def test_submit_saves_future_url_as_delayed_without_enqueueing(redis_store: RedisFrontierStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(scheduler_module.time, "time", lambda: 100.0)
    scheduler = FrontierScheduler(store=redis_store)

    result = scheduler.submit(
        "https://example.com/future",
        next_fetch_at=200.0,
    )

    assert result.status is URLSubmitStatus.DELAYED
    assert result.task is not None
    assert result.task.status is URLTaskStatus.DELAYED
    assert result.task.next_fetch_at == 200.0
    assert scheduler.get_task(result.task.url_hash) == result.task
    assert scheduler.next_task() is None


def test_promote_due_urls_moves_scheduled_task_to_ready(redis_store: RedisFrontierStore, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(scheduler_module.time, "time", lambda: 100.0)
    scheduler = FrontierScheduler(store=redis_store)
    scheduled = scheduler.submit(
        "https://example.com/future",
        next_fetch_at=200.0,
    )
    assert scheduled.task is not None

    before_due = scheduler.promote_due_urls(now=199.0)
    at_due = scheduler.promote_due_urls(now=200.0)

    assert before_due.promoted_tasks == []
    assert [task.url_hash for task in at_due.promoted_tasks] == [scheduled.task.url_hash]
    assert at_due.promoted_tasks[0].status is URLTaskStatus.READY
    dispatched = scheduler.next_task()
    assert dispatched is not None
    assert dispatched.url_hash == scheduled.task.url_hash


def test_promote_due_urls_rejects_non_positive_limit(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    with pytest.raises(ValueError, match="limit must be greater than zero"):
        scheduler.promote_due_urls(now=100.0, limit=0)


def test_set_domain_weight_delegates_to_store(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    scheduler.set_domain_weight("example.com", 3.0)

    first = scheduler.submit("https://example.com/a")
    second = scheduler.submit("https://other.example/a")
    assert first.task is not None
    assert second.task is not None
    dispatched = scheduler.prepare_dispatch("dispatcher-1")
    assert dispatched is not None
    assert dispatched.task.domain == "example.com"


def test_submit_rejects_invalid_url_without_enqueueing(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    result = scheduler.submit("mailto:test@example.com")

    assert result.status is URLSubmitStatus.REJECTED
    assert result.task is None
    assert result.normalize_result.reject_reason == "unsupported_scheme"
    assert scheduler.next_task() is None


def test_submit_detects_duplicate_after_normalization(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    first = scheduler.submit("https://Example.com/a?id=1&utm_source=x#top")
    second = scheduler.submit("https://example.com/a?id=1")

    assert first.status is URLSubmitStatus.READY
    assert second.status is URLSubmitStatus.DUPLICATE
    assert second.task is None


def test_next_task_marks_task_dispatched(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/a?id=1")
    assert submitted.task is not None

    task = scheduler.next_task()

    assert task is not None
    assert task.url_hash == submitted.task.url_hash
    assert task.status is URLTaskStatus.DISPATCHED
    assert scheduler.get_task(task.url_hash) == task


def test_complete_marks_one_time_task_done(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/a?id=1")
    assert submitted.task is not None
    dispatched = scheduler.next_task()
    assert dispatched is not None

    done = scheduler.complete(dispatched.url_hash)

    assert done is not None
    assert done.status is URLTaskStatus.DONE
    assert scheduler.get_task(dispatched.url_hash) == done


def test_fail_marks_task_dead_with_reason(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/missing")
    assert submitted.task is not None
    dispatched = scheduler.next_task()
    assert dispatched is not None

    dead = scheduler.fail(dispatched.url_hash, "not_found")

    assert dead is not None
    assert dead.status is URLTaskStatus.DEAD
    assert dead.last_error == "not_found"


def test_prepare_dispatch_returns_task_for_kafka_fetch_tasks(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/a?id=1")
    assert submitted.task is not None

    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")

    assert dispatched is not None
    assert dispatched.dispatcher_id == "dispatcher-1"
    assert dispatched.task_id
    assert dispatched.dispatched_at > 0
    assert dispatched.task.status is URLTaskStatus.DISPATCHED
    assert dispatched.task.url_hash == submitted.task.url_hash


def test_record_success_result_marks_done_and_submits_links(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    submitted = scheduler.submit("https://example.com/a?id=1")
    assert submitted.task is not None
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=200,
            fetched_at="2026-08-02T10:00:00+00:00",
            links=[
                "https://example.com/b?id=2&utm_source=x#top",
                "https://example.com/a?id=1",
            ],
        )
    )

    assert handling.status is ResultStatus.DONE
    assert handling.task is not None
    assert handling.task.status is URLTaskStatus.DONE
    assert handling.task.last_fetch_at == 1785664800.0
    assert [result.status for result in handling.submitted_links] == [
        URLSubmitStatus.READY,
        URLSubmitStatus.DUPLICATE,
    ]

    next_link_task = scheduler.next_task()
    assert next_link_task is not None
    assert next_link_task.normalized_url == "https://example.com/b?id=2"


def test_record_success_result_does_not_override_domain_policy_for_discovered_links(
    redis_store: RedisFrontierStore,
) -> None:
    # Policy Controller owns online domain_qps/domain_weights now. HostScopePolicy
    # may still exist for CLI compatibility, but discovered links must not rewrite
    # Redis policy and clobber explicit domain policies like zhihu.com=0.033 qps.
    scheduler = FrontierScheduler(
        store=redis_store,
        host_scope_policy=HostScopePolicy(
            target_hosts=("example.com",),
            target_domain_weight=3.0,
            external_domain_weight=0.1,
            external_qps=0.5,
            external_token_bucket_cap=1.0,
        )
    )
    redis_store.set_domain_policy("*", weight=1.0, qps=1.0, token_bucket_cap=1.0)
    redis_store.set_domain_policy("external.test", weight=7.0, qps=0.25, token_bucket_cap=1.0)
    scheduler.submit("https://example.com/a")
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=200,
            fetched_at="2026-08-02T10:00:00+00:00",
            links=[
                "https://news.example.com/in-scope",
                "https://external.test/out-of-scope",
            ],
        )
    )

    assert [result.status for result in handling.submitted_links] == [
        URLSubmitStatus.READY,
        URLSubmitStatus.READY,
    ]
    in_scope = handling.submitted_links[0].task
    external = handling.submitted_links[1].task
    assert in_scope is not None
    assert external is not None
    assert in_scope.domain == "news.example.com"
    assert external.domain == "external.test"

    for index in range(1, 5):
        scheduler._submit_discovered_link(f"https://news.example.com/in-scope-{index}")
        scheduler._submit_discovered_link(f"https://external.test/out-of-scope-{index}")

    dispatched_domains = []
    for index in range(2):
        dispatched = scheduler.prepare_dispatch(f"dispatcher-{index + 2}")
        assert dispatched is not None
        dispatched_domains.append(dispatched.task.domain)

    # If _submit_discovered_link still rewrote external.test to weight=0.1 and
    # qps=0.5, external.test would be throttled/low-priority here. Keeping the
    # explicit policy (weight=7, qps=0.25) makes it dispatch first, proving the
    # discovered-link path did not overwrite Policy Controller.s synced
    # policy.
    assert dispatched_domains[0] == "external.test"


def test_host_scope_policy_can_disable_subdomain_matching(redis_store: RedisFrontierStore) -> None:
    policy = HostScopePolicy(target_hosts=("example.com",), include_subdomains=False)

    assert policy.is_target_host("example.com") is True
    assert policy.is_target_host("news.example.com") is False


def test_record_success_result_marks_one_time_task_done(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/once")
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=200,
            fetched_at="2026-08-02T10:00:00Z",
        )
    )

    assert handling.status is ResultStatus.DONE
    assert handling.task is not None
    assert handling.task.status is URLTaskStatus.DONE


def test_record_success_result_uses_current_time_when_fetched_at_is_invalid(
    redis_store: RedisFrontierStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(scheduler_module.time, "time", lambda: 100.0)
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/a")
    dispatched = scheduler.prepare_dispatch("dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=200,
            fetched_at="invalid",
        )
    )

    assert handling.task is not None
    assert handling.task.last_fetch_at == 100.0


def test_record_failure_result_marks_dead(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/missing")
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=404,
        )
    )

    assert handling.status is ResultStatus.DEAD
    assert handling.task is not None
    assert handling.task.status is URLTaskStatus.DEAD
    assert handling.task.last_error == "http_404"


def test_record_retryable_failure_requeues_until_retry_limit(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store, result_max_retries=3)
    scheduler.submit("https://example.com/transient")

    for expected_retry_count in range(1, 4):
        dispatched = scheduler.prepare_dispatch(dispatcher_id=f"dispatcher-{expected_retry_count}")
        assert dispatched is not None
        handling = scheduler.record_result(
            CrawlResult(
                url_hash=dispatched.task.url_hash,
                task_id=dispatched.task_id,
                error_type="worker_exception",
            )
        )

        assert handling.status is ResultStatus.RETRY
        assert handling.task is not None
        assert handling.task.status is URLTaskStatus.READY
        assert handling.task.retry_count == expected_retry_count
        assert handling.task.last_error == "worker_exception"

    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-final")
    assert dispatched is not None
    final = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            error_type="worker_exception",
        )
    )

    assert final.status is ResultStatus.DEAD
    assert final.task is not None
    assert final.task.status is URLTaskStatus.DEAD
    assert final.task.retry_count == 4
    assert final.task.last_error == "worker_exception"


def test_record_result_rejects_stale_result(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/a?id=1")
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    handling = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id="old-task",
            status_code=200,
        )
    )

    assert handling.status is ResultStatus.STALE_RESULT
    assert handling.task is not None
    assert handling.task.status is URLTaskStatus.DISPATCHED


def test_record_result_reports_stale_when_done_cas_fails() -> None:
    current = FrontierTask(
        original_url="https://example.com/a",
        normalized_url="https://example.com/a",
        url_hash="hash-a",
        domain="example.com",
        status=URLTaskStatus.DISPATCHED,
        task_id="task-current",
        dispatcher_id="dispatcher-1",
        dispatched_at=100.0,
    )
    store = _CasFailingStore(current)
    scheduler = FrontierScheduler(store=store)

    handling = scheduler.record_result(
        CrawlResult(
            url_hash="hash-a",
            task_id="task-current",
            status_code=200,
        )
    )

    assert handling.status is ResultStatus.STALE_RESULT
    assert handling.task is store.current


def test_record_result_handles_unknown_task(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    handling = scheduler.record_result(
        CrawlResult(
            url_hash="missing",
            task_id="task-1",
            status_code=200,
        )
    )

    assert handling.status is ResultStatus.UNKNOWN_TASK
    assert handling.task is None


def test_reclaim_expired_dispatched_requeues_task_and_rejects_old_result(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)
    scheduler.submit("https://example.com/a?id=1")
    dispatched = scheduler.prepare_dispatch(dispatcher_id="dispatcher-1")
    assert dispatched is not None

    result = scheduler.reclaim_expired_dispatched(timeout_seconds=300, max_retries=3, now=dispatched.dispatched_at + 300)

    assert [task.url_hash for task in result.reclaimed_tasks] == [dispatched.task.url_hash]
    assert result.dead_tasks == []
    reclaimed = scheduler.get_task(dispatched.task.url_hash)
    assert reclaimed is not None
    assert reclaimed.status is URLTaskStatus.READY
    assert reclaimed.retry_count == 1

    stale = scheduler.record_result(
        CrawlResult(
            url_hash=dispatched.task.url_hash,
            task_id=dispatched.task_id,
            status_code=200,
        )
    )

    assert stale.status is ResultStatus.STALE_RESULT


class _CasFailingStore:
    def __init__(self, task: FrontierTask) -> None:
        self.current = task

    def get_task(self, _url_hash: str) -> FrontierTask:
        return self.current

    def mark_done(
        self,
        _url_hash: str,
        last_fetch_at: float | None = None,
        *,
        task_id: str | None = None,
    ) -> None:
        return None
