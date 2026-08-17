import json

import policy_controller.cli as cli
from policy_controller.cli import build_parser, main
from tests.fakes import FakePolicyStore


class _FakeFrontierStore:
    def __init__(self) -> None:
        self.policy_calls: list[tuple[str, float, float, float]] = []
        self.seed_calls: list[tuple[object, float]] = []
        self.seed_result = None

    def set_domain_policy(
        self,
        domain: str,
        weight: float,
        qps: float,
        token_bucket_cap: float,
        **_: float,
    ) -> None:
        self.policy_calls.append((domain, weight, qps, token_bucket_cap))

    def enqueue_seed_task(self, task, now: float):
        self.seed_calls.append((task, now))
        return self.seed_result


class _FailingFrontierStore(_FakeFrontierStore):
    def set_domain_policy(
        self,
        domain: str,
        weight: float,
        qps: float,
        token_bucket_cap: float,
        **_: float,
    ) -> None:
        raise RuntimeError("redis unavailable")


def test_main_without_command_prints_help_without_connecting(capsys) -> None:
    exit_code = main([])

    assert exit_code == 0
    assert "Control seed revisit and domain policy" in capsys.readouterr().out


def test_cli_uses_shared_mysql_environment(monkeypatch) -> None:
    monkeypatch.setenv("WEBONE_MYSQL_HOST", "mysql.example.com")
    monkeypatch.setenv("WEBONE_MYSQL_PORT", "3307")
    monkeypatch.setenv("WEBONE_MYSQL_USER", "policy-user")
    monkeypatch.setenv("WEBONE_MYSQL_PASSWORD", "policy-password")
    monkeypatch.setenv("WEBONE_POLICY_MYSQL_DATABASE", "policy_db")

    args = build_parser().parse_args(["register-seed", "--url", "https://example.com/"])

    assert args.mysql_host == "mysql.example.com"
    assert args.mysql_port == 3307
    assert args.mysql_user == "policy-user"
    assert args.mysql_password == "policy-password"
    assert args.mysql_database == "policy_db"


def test_register_seed_command_accepts_initial_interval(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)

    exit_code = main(
        [
            "register-seed",
            "--url",
            "https://example.com/news",
            "--revisit-interval-seconds",
            "7200",
            "--now",
            "1000",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["domain"] == "example.com"
    assert payload["revisit_interval_seconds"] == 7200.0
    assert payload["next_fetch_at"] == 1000.0


def test_set_default_domain_policy_command(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    frontier_store = _FakeFrontierStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(cli, "_new_frontier_store", lambda redis_url, redis_namespace: frontier_store)

    exit_code = main(
        [
            "set-default-domain-policy",
            "--weight",
            "0.1",
            "--qps",
            "0.5",
            "--token-bucket-cap",
            "2",
            "--redis-namespace",
            "webone:test",
            "--now",
            "1000",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["status"] == "applied"
    assert payload["mysql_saved"] is True
    assert payload["redis_updated"] is True
    assert payload["retry_required"] is False
    assert payload["policy"]["domain"] == "*"
    assert payload["policy"]["weight"] == 0.1
    assert payload["policy"]["qps"] == 0.5
    assert payload["policy"]["effective_qps"] == 0.5
    assert payload["redis_namespace"] == "webone:test"
    assert store.get_domain_policy("*").token_bucket_cap == 2.0
    assert frontier_store.policy_calls == [("*", 0.1, 0.5, 2.0)]


def test_set_domain_policy_command_syncs_specific_domain(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    frontier_store = _FakeFrontierStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(cli, "_new_frontier_store", lambda redis_url, redis_namespace: frontier_store)

    exit_code = main(
        [
            "set-domain-policy",
            "--domain",
            "WWW.Example-A.TEST.",
            "--weight",
            "10",
            "--qps",
            "0.0333",
            "--token-bucket-cap",
            "1",
            "--redis-namespace",
            "webone:test",
            "--now",
            "1000",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["status"] == "applied"
    assert payload["mysql_saved"] is True
    assert payload["redis_updated"] is True
    assert payload["policy"]["domain"] == "example-a.test"
    assert payload["policy"]["weight"] == 10.0
    assert payload["policy"]["qps"] == 0.0333
    assert payload["policy"]["token_bucket_cap"] == 1.0
    assert payload["policy"]["effective_qps"] == 0.0333
    assert store.get_domain_policy("example-a.test").qps == 0.0333
    assert frontier_store.policy_calls == [("example-a.test", 10.0, 0.0333, 1.0)]


def test_set_default_domain_policy_reports_mysql_saved_when_redis_fails(
    monkeypatch,
    capsys,
) -> None:
    store = FakePolicyStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(
        cli,
        "_new_frontier_store",
        lambda redis_url, redis_namespace: _FailingFrontierStore(),
    )

    exit_code = main(
        [
            "set-default-domain-policy",
            "--weight",
            "0.1",
            "--qps",
            "0.5",
            "--token-bucket-cap",
            "2",
            "--redis-namespace",
            "webone:test",
            "--now",
            "1000",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["status"] == "redis_update_failed"
    assert payload["mysql_saved"] is True
    assert payload["redis_updated"] is False
    assert payload["retry_required"] is True
    assert "rerun the same command" in payload["message"]
    assert payload["error"] == "redis unavailable"
    assert store.get_domain_policy("*").qps == 0.5


def test_sync_due_seeds_once_enqueues_due_seed(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    frontier_store = _FakeFrontierStore()
    seed = store_seed(store)
    from frontier.models import URLTaskStatus

    frontier_store.seed_result = make_frontier_task(seed, URLTaskStatus.READY)
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(cli, "_new_frontier_store", lambda redis_url, redis_namespace: frontier_store)

    exit_code = main(
        [
            "sync-due-seeds-once",
            "--now",
            "1000",
            "--limit",
            "10",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["due_count"] == 1
    assert payload["redis_updated_count"] == 1
    assert payload["revisit_scheduled_count"] == 1
    assert payload["results"][0]["frontier_status"] == "ready"
    assert frontier_store.seed_calls[0][0].url_hash == seed.url_hash
    assert store.get_seed(seed.url_hash).next_fetch_at == 1000.0 + seed.revisit_interval_seconds


def test_sync_due_seeds_loop_sleeps_on_empty_batches(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    sleeps: list[float] = []
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(cli.time, "sleep", sleeps.append)

    exit_code = main(
        [
            "sync-due-seeds-loop",
            "--idle-sleep-seconds",
            "0.25",
            "--max-iterations",
            "2",
        ]
    )

    assert exit_code == 0
    assert capsys.readouterr().out == ""
    assert sleeps == [0.25, 0.25]


def test_worker_runs_feedback_and_seed_loops(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    calls: list[tuple[str, object]] = []
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    monkeypatch.setattr(
        cli,
        "_consume_domain_feedback_loop",
        lambda args, controller: calls.append(("feedback", args)) or 0,
    )
    monkeypatch.setattr(
        cli,
        "_sync_due_seeds_loop",
        lambda args, controller: calls.append(("seed", args)) or 0,
    )
    monkeypatch.setattr(
        cli,
        "_consume_seed_feedback_loop",
        lambda args, controller: calls.append(("seed-feedback", args)) or 0,
    )

    exit_code = main(
        [
            "worker",
            "--feedback-group-id",
            "feedback-group",
            "--seed-feedback-group-id",
            "seed-feedback-group",
            "--seed-candidate-topic",
            "seed-candidates",
            "--seed-freshness-topic",
            "seed-freshness",
            "--seed-limit",
            "7",
            "--max-iterations",
            "1",
            "--health-port",
            "0",
        ]
    )

    assert exit_code == 0
    assert capsys.readouterr().out == ""
    by_name = {name: args for name, args in calls}
    assert by_name["feedback"].group_id == "feedback-group"
    assert by_name["seed"].limit == 7
    assert by_name["seed-feedback"].group_id == "seed-feedback-group"
    assert by_name["seed-feedback"].seed_candidate_topic == "seed-candidates"
    assert by_name["seed-feedback"].seed_freshness_topic == "seed-freshness"


def test_consume_seed_feedback_once_reports_handler_result(monkeypatch, capsys) -> None:
    store = FakePolicyStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)

    class _Handler:
        def __init__(self) -> None:
            self.closed = False

        def poll_once(self, timeout_seconds: float):
            from policy_controller.kafka.feedback_handler import KafkaFeedbackStatus
            from policy_controller.kafka.seed_feedback_handler import KafkaSeedFeedbackHandling

            return KafkaSeedFeedbackHandling(
                status=KafkaFeedbackStatus.HANDLED,
                feedback_type="seed_candidate",
            )

        def close(self) -> None:
            self.closed = True

    handler = _Handler()
    monkeypatch.setattr(cli, "_new_seed_feedback_handler", lambda args, controller: handler)

    exit_code = main(
        [
            "consume-seed-feedback-once",
            "--seed-candidate-topic",
            "seed-candidates",
            "--seed-freshness-topic",
            "seed-freshness",
            "--timeout-seconds",
            "0",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["status"] == "handled"
    assert payload["feedback_type"] == "seed_candidate"
    assert handler.closed is True


def test_consume_seed_feedback_loop_retries_on_consume_error_without_crashing(
    monkeypatch,
    capsys,
) -> None:
    store = FakePolicyStore()
    monkeypatch.setattr(cli, "_new_policy_store", lambda args: store)
    sleeps: list[float] = []
    monkeypatch.setattr(cli, "_sleep_loop", lambda args, seconds: sleeps.append(seconds))

    from policy_controller.kafka.feedback_handler import KafkaFeedbackStatus
    from policy_controller.kafka.seed_feedback_handler import KafkaSeedFeedbackHandling

    class _Handler:
        def __init__(self) -> None:
            self.closed = False
            # 第一次消费遇到 topic 不存在(consume_failed),之后再无消息。
            self._results = [
                KafkaSeedFeedbackHandling(
                    status=KafkaFeedbackStatus.CONSUME_FAILED,
                    error="Subscribed topic not available: cleaner_seed_candidate",
                ),
                KafkaSeedFeedbackHandling(status=KafkaFeedbackStatus.NO_MESSAGE),
            ]

        def poll_once(self, timeout_seconds: float):
            return self._results.pop(0)

        def close(self) -> None:
            self.closed = True

    handler = _Handler()
    monkeypatch.setattr(cli, "_new_seed_feedback_handler", lambda args, controller: handler)

    exit_code = main(
        [
            "consume-seed-feedback-loop",
            "--timeout-seconds",
            "0",
            "--idle-sleep-seconds",
            "0.1",
            "--max-iterations",
            "2",
        ]
    )

    # 消费错误不再打崩 loop:正常退出、退避两次、记录一条可恢复错误日志。
    assert exit_code == 0
    assert handler.closed is True
    assert sleeps == [0.1, 0.1]
    logged = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.strip()]
    retry_events = [e for e in logged if e.get("status") == "consume_retryable_error"]
    assert len(retry_events) == 1
    assert retry_events[0]["loop"] == "consume-seed-feedback-loop"
    assert retry_events[0]["result_status"] == "consume_failed"


def store_seed(store: FakePolicyStore):
    from policy_controller.models import new_seed_policy

    seed = new_seed_policy("https://example.com/news", now=1000.0, cleaner_interval_seconds=3600.0)
    store.upsert_seed(seed)
    return seed


def make_frontier_task(seed, status):
    from frontier.models import FrontierTask

    return FrontierTask(
        original_url=seed.normalized_url,
        normalized_url=seed.normalized_url,
        url_hash=seed.url_hash,
        domain=seed.domain,
        status=status,
    )
