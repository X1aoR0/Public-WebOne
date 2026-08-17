from __future__ import annotations

import json
import uuid

import pytest

import frontier.cli as cli
from frontier.cli import main
from frontier.kafka.dispatcher import DispatchStatus, KafkaDispatchResult
from frontier.kafka.result_handler import KafkaResultHandling, KafkaResultStatus
from frontier.models import DomainWakeResult, PromotionResult, ReclaimResult
from frontier.store.redis import RedisFrontierStore

pytest.importorskip("redis")


def test_main_prints_help_when_no_command(capsys) -> None:
    exit_code = main([])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "Normalize and schedule URLs" in captured.out
    assert "normalize" in captured.out


def test_normalize_command_prints_json(capsys) -> None:
    exit_code = main(["normalize", "https://Example.com/a?utm_source=x&id=1#top"])
    captured = capsys.readouterr()

    payload = json.loads(captured.out)
    assert exit_code == 0
    assert payload["normalized_url"] == "https://example.com/a?id=1"
    assert payload["rejected"] is False
    assert payload["removed_query_params"] == ["utm_source"]


def test_normalize_command_returns_one_for_rejected_url(capsys) -> None:
    exit_code = main(["normalize", "mailto:test@example.com"])
    captured = capsys.readouterr()

    payload = json.loads(captured.out)
    assert exit_code == 1
    assert payload["rejected"] is True
    assert payload["reject_reason"] == "unsupported_scheme"


def test_submit_passes_next_fetch_at(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)
    monkeypatch.setattr(cli.events, "submit_url_completed", lambda result, namespace: None)

    exit_code = main(
        [
            "submit",
            "--url",
            "https://example.com/future",
            "--next-fetch-at",
            "200",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert scheduler.submit_calls == [
        ("https://example.com/future", 200.0)
    ]
    assert payload["status"] == "delayed"
    assert payload["task"]["status"] == "delayed"


def test_promote_due_once_passes_time_and_limit(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)

    exit_code = main(
        [
            "promote-due-once",
            "--now",
            "200",
            "--limit",
            "5",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert scheduler.promote_calls == [(200.0, 5)]
    assert payload == {"promoted_tasks": []}


def test_promote_due_loop_only_sleeps_on_empty_batches(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    scheduler.promote_results = [
        PromotionResult(promoted_tasks=[_fake_task()]),
        PromotionResult(),
    ]
    sleeps: list[float] = []
    events: list[tuple[PromotionResult, int]] = []
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    monkeypatch.setattr(cli.events, "promote_due_loop_iteration", lambda result, iteration: events.append((result, iteration)))

    exit_code = main(
        [
            "promote-due-loop",
            "--limit",
            "5",
            "--idle-sleep-seconds",
            "0.25",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert scheduler.promote_calls == [(None, 5), (None, 5)]
    assert captured.out == ""
    assert [iteration for _, iteration in events] == [1, 2]
    assert len(events[0][0].promoted_tasks) == 1
    assert events[1][0].promoted_tasks == []
    assert sleeps == [0.25]


def test_set_domain_weight_passes_policy_to_scheduler(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)

    exit_code = main(
        [
            "set-domain-weight",
            "--domain",
            "example.com",
            "--weight",
            "4",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert scheduler.weight_calls == [("example.com", 4.0)]
    assert payload == {"domain": "example.com", "weight": 4.0}


def test_set_domain_rate_passes_policy_to_scheduler(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)

    exit_code = main(
        [
            "set-domain-rate",
            "--domain",
            "example.com",
            "--qps",
            "2",
            "--token-bucket-cap",
            "4",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert scheduler.rate_calls == [("example.com", 2.0, 4.0)]
    assert payload == {"token_bucket_cap": 4.0, "domain": "example.com", "qps": 2.0}


def test_new_scheduler_builds_host_scope_policy_from_args(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    class FakeRedisStore:
        def __init__(self, redis_url: str, namespace: str) -> None:
            captured["redis_url"] = redis_url
            captured["namespace"] = namespace

    monkeypatch.setattr(cli, "RedisFrontierStore", FakeRedisStore)
    args = cli.build_parser().parse_args(
        [
            "worker",
            "--redis-url",
            "redis://redis:6379/0",
            "--redis-namespace",
            "webone:test",
            "--target-host",
            "https://Ahu.edu.cn/",
            "--target-host",
            "news.ahu.edu.cn",
            "--target-domain-weight",
            "4",
            "--external-domain-weight",
            "0.05",
            "--external-qps",
            "0.1",
            "--external-token-bucket-cap",
            "1",
        ]
    )

    scheduler = cli.new_scheduler(args)

    assert captured == {
        "redis_url": "redis://redis:6379/0",
        "namespace": "webone:test",
    }
    policy = scheduler._host_scope_policy
    assert policy.target_hosts == ("ahu.edu.cn", "news.ahu.edu.cn")
    assert policy.target_domain_weight == 4.0
    assert policy.external_domain_weight == 0.05
    assert policy.external_qps == 0.1
    assert policy.external_token_bucket_cap == 1.0


def test_parser_reads_infrastructure_defaults_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBONE_REDIS_URL", "redis://redis:6379/0")
    monkeypatch.setenv("WEBONE_REDIS_NAMESPACE", "webone:env")
    monkeypatch.setenv("WEBONE_KAFKA_BOOTSTRAP", "redpanda:9092")
    monkeypatch.setenv("WEBONE_FETCH_TASKS_TOPIC", "fetch_tasks_env")
    monkeypatch.setenv("WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results_env")

    args = cli.build_parser().parse_args(["worker"])

    assert args.redis_url == "redis://redis:6379/0"
    assert args.redis_namespace == "webone:env"
    assert args.kafka_bootstrap == "redpanda:9092"
    assert args.fetch_tasks_topic == "fetch_tasks_env"
    assert args.crawl_results_topic == "crawl_results_env"


def test_wake_domain_once_passes_time_and_limit(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)

    exit_code = main(
        [
            "wake-domain-once",
            "--now",
            "200",
            "--limit",
            "5",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert scheduler.wake_calls == [(200.0, 5)]
    assert payload == {"woken_domains": []}


def test_wake_domain_loop_only_sleeps_on_empty_batches(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    scheduler.wake_results = [
        DomainWakeResult(woken_domains=["example.com"]),
        DomainWakeResult(),
    ]
    sleeps: list[float] = []
    events: list[tuple[DomainWakeResult, int]] = []
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    monkeypatch.setattr(cli.events, "wake_domain_loop_iteration", lambda result, iteration: events.append((result, iteration)))

    exit_code = main(
        [
            "wake-domain-loop",
            "--limit",
            "5",
            "--idle-sleep-seconds",
            "0.25",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert scheduler.wake_calls == [(None, 5), (None, 5)]
    assert captured.out == ""
    assert [iteration for _, iteration in events] == [1, 2]
    assert events[0][0].woken_domains == ["example.com"]
    assert events[1][0].woken_domains == []
    assert sleeps == [0.25]


def test_reclaim_once_command_requeues_expired_dispatched(capsys) -> None:
    namespace = f"webone:test:{uuid.uuid4().hex}"
    store = RedisFrontierStore(namespace=namespace)
    try:
        store.ping()
    except Exception as exc:  # pragma: no cover - depends on local Redis service
        pytest.skip(f"Redis is not available: {exc}")

    try:
        submit_code = main(
            [
                "submit",
                "--redis-namespace",
                namespace,
                "--url",
                "https://example.com/a?id=1",
            ]
        )
        capsys.readouterr()
        dispatched = store.prepare_dispatch("dispatcher-1", "task-1", dispatched_at=100.0)
        assert dispatched is not None
        reclaim_code = main(
            [
                "reclaim-once",
                "--redis-namespace",
                namespace,
                "--lease-seconds",
                "0",
                "--max-retries",
                "3",
            ]
        )
        captured = capsys.readouterr()
    finally:
        store.clear_namespace()

    payload = json.loads(captured.out)
    assert submit_code == 0
    assert reclaim_code == 0
    assert len(payload["reclaimed_tasks"]) == 1
    assert payload["reclaimed_tasks"][0]["status"] == "ready"


def test_reclaim_loop_runs_periodically(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = _FakeScheduler()
    scheduler.reclaim_results = [
        ReclaimResult(reclaimed_tasks=[_fake_task()]),
        ReclaimResult(),
    ]
    sleeps: list[float] = []
    events: list[tuple[ReclaimResult, int]] = []
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    monkeypatch.setattr(cli.events, "reclaim_loop_iteration", lambda result, iteration: events.append((result, iteration)))

    exit_code = main(
        [
            "reclaim-loop",
            "--lease-seconds",
            "30",
            "--max-retries",
            "2",
            "--interval-seconds",
            "0.5",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out == ""
    assert scheduler.reclaim_calls == [(30, 2), (30, 2)]
    assert [iteration for _, iteration in events] == [1, 2]
    assert len(events[0][0].reclaimed_tasks) == 1
    assert events[1][0].reclaimed_tasks == []
    assert sleeps == [0.5, 0.5]


def test_dispatch_loop_respects_max_iterations(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_dispatcher = _FakeDispatcher(
        [
            KafkaDispatchResult(status=DispatchStatus.DISPATCHED),
            KafkaDispatchResult(status=DispatchStatus.DISPATCHED),
        ]
    )
    fake_queue_depth = _FakeQueueDepth([18, 20])
    monkeypatch.setattr(cli, "new_scheduler", lambda args: object())
    monkeypatch.setattr(cli, "KafkaTaskDispatcher", lambda **kwargs: fake_dispatcher)
    monkeypatch.setattr(cli, "KafkaTaskQueueDepth", lambda **kwargs: fake_queue_depth)
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)
    events: list[tuple[KafkaDispatchResult, str, int]] = []
    monkeypatch.setattr(
        cli.events,
        "dispatch_loop_iteration",
        lambda result, dispatcher_id, iteration: events.append((result, dispatcher_id, iteration)),
    )

    exit_code = main(
        [
            "dispatch-loop",
            "--dispatcher-id",
            "dispatcher-test",
            "--fetcher-group-id",
            "fetcher-test",
            "--pending-target",
            "20",
            "--idle-sleep-seconds",
            "0.1",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out == ""
    assert fake_dispatcher.calls == ["dispatcher-test", "dispatcher-test"]
    assert [(dispatcher_id, iteration) for _, dispatcher_id, iteration in events] == [
        ("dispatcher-test", 1),
        ("dispatcher-test", 1),
    ]
    assert [result.status for result, _, _ in events] == [
        DispatchStatus.DISPATCHED,
        DispatchStatus.DISPATCHED,
    ]
    assert fake_queue_depth.calls == 2
    assert fake_queue_depth.closed is True


def test_dispatch_loop_exits_on_publish_failure(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_dispatcher = _FakeDispatcher(
        [
            KafkaDispatchResult(status=DispatchStatus.PRODUCE_FAILED, error="produce failed")
        ]
    )
    fake_queue_depth = _FakeQueueDepth([0])
    monkeypatch.setattr(cli, "new_scheduler", lambda args: object())
    monkeypatch.setattr(cli, "KafkaTaskDispatcher", lambda **kwargs: fake_dispatcher)
    monkeypatch.setattr(cli, "KafkaTaskQueueDepth", lambda **kwargs: fake_queue_depth)
    events: list[tuple[KafkaDispatchResult, str, int]] = []
    monkeypatch.setattr(
        cli.events,
        "dispatch_loop_iteration",
        lambda result, dispatcher_id, iteration: events.append((result, dispatcher_id, iteration)),
    )

    exit_code = main(
        [
            "dispatch-loop",
            "--dispatcher-id",
            "dispatcher-test",
            "--max-iterations",
            "10",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert captured.out == ""
    assert fake_dispatcher.calls == ["dispatcher-test"]
    assert [(result.status, dispatcher_id, iteration) for result, dispatcher_id, iteration in events] == [
        (DispatchStatus.PRODUCE_FAILED, "dispatcher-test", 1)
    ]
    assert fake_queue_depth.closed is True


def test_consume_result_loop_sleeps_on_empty_poll(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_handler = _FakeResultHandler(
        [
            KafkaResultHandling(status=KafkaResultStatus.NO_MESSAGE),
            KafkaResultHandling(status=KafkaResultStatus.HANDLED),
        ]
    )
    sleeps: list[float] = []
    events: list[tuple[KafkaResultHandling, int]] = []
    handler_kwargs: list[dict[str, object]] = []
    scheduler = object()
    monkeypatch.setattr(cli, "new_scheduler", lambda args: scheduler)
    monkeypatch.setattr(cli, "KafkaResultHandler", lambda **kwargs: handler_kwargs.append(kwargs) or fake_handler)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)
    monkeypatch.setattr(
        cli.events,
        "consume_result_loop_iteration",
        lambda result, iteration: events.append((result, iteration)),
    )

    exit_code = main(
        [
            "consume-result-loop",
            "--timeout-seconds",
            "0.5",
            "--idle-sleep-seconds",
            "0.25",
            "--auto-offset-reset",
            "latest",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out == ""
    assert handler_kwargs == [
        {
            "scheduler": scheduler,
            "bootstrap_servers": "localhost:9092",
            "topic": "crawl_results",
            "group_id": "frontier-cli-result-consumer",
            "auto_offset_reset": "latest",
        }
    ]
    assert fake_handler.poll_calls == [0.5, 0.5]
    assert fake_handler.closed is True
    assert sleeps == [0.25]
    assert [(result.status, iteration) for result, iteration in events] == [
        (KafkaResultStatus.NO_MESSAGE, 1),
        (KafkaResultStatus.HANDLED, 2),
    ]


def test_consume_result_loop_exits_on_consume_failure(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_handler = _FakeResultHandler(
        [
            KafkaResultHandling(status=KafkaResultStatus.CONSUME_FAILED, error="boom"),
            KafkaResultHandling(status=KafkaResultStatus.HANDLED),
        ]
    )
    events: list[tuple[KafkaResultHandling, int]] = []
    monkeypatch.setattr(cli, "new_scheduler", lambda args: object())
    monkeypatch.setattr(cli, "KafkaResultHandler", lambda **kwargs: fake_handler)
    monkeypatch.setattr(
        cli.events,
        "consume_result_loop_iteration",
        lambda result, iteration: events.append((result, iteration)),
    )

    exit_code = main(
        [
            "consume-result-loop",
            "--max-iterations",
            "10",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert captured.out == ""
    assert fake_handler.poll_calls == [5.0]
    assert fake_handler.closed is True
    assert [(result.status, iteration) for result, iteration in events] == [
        (KafkaResultStatus.CONSUME_FAILED, 1)
    ]


def test_consume_result_loop_continues_after_invalid_message(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_handler = _FakeResultHandler(
        [
            KafkaResultHandling(status=KafkaResultStatus.INVALID_MESSAGE, error="bad json"),
            KafkaResultHandling(status=KafkaResultStatus.HANDLED),
        ]
    )
    events: list[tuple[KafkaResultHandling, int]] = []
    monkeypatch.setattr(cli, "new_scheduler", lambda args: object())
    monkeypatch.setattr(cli, "KafkaResultHandler", lambda **kwargs: fake_handler)
    monkeypatch.setattr(
        cli.events,
        "consume_result_loop_iteration",
        lambda result, iteration: events.append((result, iteration)),
    )

    exit_code = main(
        [
            "consume-result-loop",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out == ""
    assert fake_handler.poll_calls == [5.0, 5.0]
    assert fake_handler.closed is True
    assert [(result.status, iteration) for result, iteration in events] == [
        (KafkaResultStatus.INVALID_MESSAGE, 1),
        (KafkaResultStatus.HANDLED, 2),
    ]


def test_worker_runs_all_frontier_loops(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, object]] = []
    monkeypatch.setattr(cli, "_promote_due_loop", lambda args: calls.append(("promote", args)) or 0)
    monkeypatch.setattr(cli, "_wake_domain_loop", lambda args: calls.append(("wake", args)) or 0)
    monkeypatch.setattr(cli, "_dispatch_loop", lambda args: calls.append(("dispatch", args)) or 0)
    monkeypatch.setattr(cli, "_consume_result_loop", lambda args: calls.append(("consume", args)) or 0)
    monkeypatch.setattr(cli, "_reclaim_loop", lambda args: calls.append(("reclaim", args)) or 0)
    failures: list[tuple[str, int | None, BaseException | None]] = []
    monkeypatch.setattr(cli.events, "frontier_worker_loop_failed", lambda name, exit_code, exc: failures.append((name, exit_code, exc)))

    exit_code = main(
        [
            "worker",
            "--redis-url",
            "redis://redis:6379/0",
            "--redis-namespace",
            "webone:test",
            "--kafka-bootstrap",
            "redpanda:9092",
            "--fetch-tasks-topic",
            "fetch_tasks_test",
            "--crawl-results-topic",
            "crawl_results_test",
            "--max-iterations",
            "1",
            "--promote-limit",
            "11",
            "--wake-limit",
            "12",
            "--dispatcher-id",
            "worker-dispatcher",
            "--fetcher-group-id",
            "webone-fetcher-worker",
            "--dispatch-pending-target",
            "12",
            "--result-group-id",
            "worker-group",
            "--result-auto-offset-reset",
            "latest",
            "--reclaim-lease-seconds",
            "30",
            "--reclaim-max-retries",
            "2",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out == ""
    assert {name for name, _ in calls} == {"promote", "wake", "dispatch", "consume", "reclaim"}
    by_name = {name: args for name, args in calls}
    assert by_name["promote"].limit == 11
    assert by_name["wake"].limit == 12
    assert by_name["dispatch"].dispatcher_id == "worker-dispatcher"
    assert by_name["dispatch"].fetch_tasks_topic == "fetch_tasks_test"
    assert by_name["dispatch"].fetcher_group_id == "webone-fetcher-worker"
    assert by_name["dispatch"].pending_target == 12
    assert by_name["consume"].group_id == "worker-group"
    assert by_name["consume"].crawl_results_topic == "crawl_results_test"
    assert by_name["consume"].auto_offset_reset == "latest"
    assert by_name["reclaim"].timeout_seconds == 30
    assert by_name["reclaim"].max_retries == 2
    assert all(args.redis_url == "redis://redis:6379/0" for _, args in calls)
    assert all(args.redis_namespace == "webone:test" for _, args in calls)
    assert failures == []


def test_worker_returns_failure_when_any_loop_fails(
    capsys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cli, "_promote_due_loop", lambda args: 0)
    monkeypatch.setattr(cli, "_wake_domain_loop", lambda args: 0)
    monkeypatch.setattr(cli, "_dispatch_loop", lambda args: 1)
    monkeypatch.setattr(cli, "_consume_result_loop", lambda args: 0)
    monkeypatch.setattr(cli, "_reclaim_loop", lambda args: 0)
    failures: list[tuple[str, int | None, BaseException | None]] = []
    monkeypatch.setattr(cli.events, "frontier_worker_loop_failed", lambda name, exit_code, exc: failures.append((name, exit_code, exc)))

    exit_code = main(["worker", "--max-iterations", "1", "--health-port", "0"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert captured.out == ""
    assert failures == [("dispatch-loop", 1, None)]


class _FakeDispatcher:
    def __init__(self, results: list[KafkaDispatchResult]) -> None:
        self.results = list(results)
        self.calls: list[str] = []

    def dispatch_one(self, dispatcher_id: str) -> KafkaDispatchResult:
        self.calls.append(dispatcher_id)
        return self.results.pop(0)


class _FakeQueueDepth:
    def __init__(self, pending: list[int]) -> None:
        self.pending = list(pending)
        self.calls = 0
        self.closed = False

    def pending_count(self) -> int:
        self.calls += 1
        return self.pending.pop(0)

    def close(self) -> None:
        self.closed = True


class _FakeResultHandler:
    def __init__(self, results: list[KafkaResultHandling]) -> None:
        self.results = list(results)
        self.poll_calls: list[float] = []
        self.closed = False

    def poll_once(self, timeout_seconds: float):
        self.poll_calls.append(timeout_seconds)
        return self.results.pop(0)

    def close(self) -> None:
        self.closed = True


class _FakeScheduler:
    def __init__(self) -> None:
        self.submit_calls: list[tuple[str, float | None]] = []
        self.promote_calls: list[tuple[float | None, int]] = []
        self.promote_results: list[PromotionResult] = []
        self.weight_calls: list[tuple[str, float]] = []
        self.rate_calls: list[tuple[str, float, float]] = []
        self.wake_calls: list[tuple[float | None, int]] = []
        self.wake_results: list[DomainWakeResult] = []
        self.reclaim_calls: list[tuple[int, int]] = []
        self.reclaim_results: list[ReclaimResult] = []

    def submit(
        self,
        url: str,
        next_fetch_at: float | None = None,
    ):
        from frontier.models import FrontierTask, NormalizeResult, URLSubmitResult, URLSubmitStatus, URLTaskStatus

        self.submit_calls.append((url, next_fetch_at))
        normalized = NormalizeResult(
            original_url=url,
            normalized_url=url,
            url_hash="hash-future",
            rejected=False,
            reject_reason=None,
        )
        task = FrontierTask(
            original_url=url,
            normalized_url=url,
            url_hash="hash-future",
            domain="example.com",
            next_fetch_at=next_fetch_at or 0.0,
            status=URLTaskStatus.DELAYED,
        )
        return URLSubmitResult(status=URLSubmitStatus.DELAYED, normalize_result=normalized, task=task)

    def promote_due_urls(self, now: float | None = None, limit: int = 100) -> PromotionResult:
        self.promote_calls.append((now, limit))
        if self.promote_results:
            return self.promote_results.pop(0)
        return PromotionResult()

    def set_domain_weight(self, domain: str, weight: float) -> None:
        self.weight_calls.append((domain, weight))

    def set_domain_rate(self, domain: str, qps: float, token_bucket_cap: float) -> None:
        self.rate_calls.append((domain, qps, token_bucket_cap))

    def wake_due_domains(self, now: float | None = None, limit: int = 100) -> DomainWakeResult:
        self.wake_calls.append((now, limit))
        if self.wake_results:
            return self.wake_results.pop(0)
        return DomainWakeResult()

    def reclaim_expired_dispatched(self, timeout_seconds: int = 300, max_retries: int = 3) -> ReclaimResult:
        self.reclaim_calls.append((timeout_seconds, max_retries))
        if self.reclaim_results:
            return self.reclaim_results.pop(0)
        return ReclaimResult()


def _fake_task():
    from frontier.models import FrontierTask

    return FrontierTask(
        original_url="https://example.com/a",
        normalized_url="https://example.com/a",
        url_hash="hash-a",
        domain="example.com",
    )
