"""WebOne Policy Controller 的命令行入口。"""

from __future__ import annotations

import argparse
import json
import os
from queue import Queue
from threading import Event, Thread
import time
from typing import Callable

from policy_controller import __version__
from policy_controller.health import start_liveness_server
from policy_controller.controller import PolicyController
from policy_controller.kafka.feedback_handler import KafkaDomainFeedbackHandler
from policy_controller.kafka.seed_feedback_handler import KafkaSeedFeedbackHandler
from policy_controller.redis_writer import FrontierRedisWriter, RedisSeedWrite
from policy_controller.models import DomainPolicy, DomainQualityFeedback, SeedFreshnessFeedback, SeedPolicy


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="webone-policy-controller",
        description="Control seed revisit and domain policy for the WebOne crawl pipeline.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "--cleaner-interval-seconds",
        type=float,
        default=86400.0,
        help="Minimum useful seed revisit interval; defaults to one day.",
    )
    parser.add_argument(
        "--max-revisit-interval-seconds",
        type=float,
        default=30 * 86400.0,
        help="Maximum seed revisit interval; defaults to 30 days.",
    )
    add_mysql_args(parser)
    subparsers = parser.add_subparsers(dest="command")

    register = subparsers.add_parser("register-seed", help="Register one seed URL in the policy store.")
    register.add_argument("--url", required=True, help="Normalized seed URL.")
    register.add_argument(
        "--revisit-interval-seconds",
        type=float,
        help="Initial revisit interval; defaults to --cleaner-interval-seconds.",
    )
    register.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")

    default_domain = subparsers.add_parser(
        "set-default-domain-policy",
        help='Create or replace the domain="*" default policy.',
    )
    default_domain.add_argument("--weight", required=True, type=float)
    default_domain.add_argument("--qps", required=True, type=float)
    default_domain.add_argument("--token-bucket-cap", required=True, type=float)
    default_domain.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    add_frontier_store_args(default_domain)

    domain_policy = subparsers.add_parser(
        "set-domain-policy",
        help="Create or replace one explicit domain policy.",
    )
    domain_policy.add_argument("--domain", required=True, help='Domain name, for example "example.com" or "*".')
    domain_policy.add_argument("--weight", required=True, type=float)
    domain_policy.add_argument("--qps", required=True, type=float)
    domain_policy.add_argument("--token-bucket-cap", required=True, type=float)
    domain_policy.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    add_frontier_store_args(domain_policy)

    due = subparsers.add_parser("due-seeds", help="List due seeds from the policy store.")
    due.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    due.add_argument("--limit", type=int, default=100)

    seed_feedback = subparsers.add_parser(
        "apply-seed-feedback",
        help="Apply one cleaner_seed_freshness feedback JSON payload.",
    )
    seed_feedback.add_argument("--json", required=True, help="Feedback JSON object.")

    domain_feedback = subparsers.add_parser(
        "apply-domain-feedback",
        help="Apply one domain feedback JSON payload.",
    )
    domain_feedback.add_argument("--json", required=True, help="Feedback JSON object.")

    consume_domain_feedback = subparsers.add_parser(
        "consume-domain-feedback-once",
        help="Consume one Kafka domain_feedback event into policy state.",
    )
    add_kafka_args(consume_domain_feedback)
    add_frontier_store_args(consume_domain_feedback)
    consume_domain_feedback.add_argument("--group-id", default="policy-controller-feedback-consumer")
    consume_domain_feedback.add_argument("--timeout-seconds", type=float, default=5.0)
    consume_domain_feedback.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="latest")

    consume_domain_feedback_loop = subparsers.add_parser(
        "consume-domain-feedback-loop",
        help="Continuously consume Kafka domain_feedback events into policy state.",
    )
    add_kafka_args(consume_domain_feedback_loop)
    add_frontier_store_args(consume_domain_feedback_loop)
    consume_domain_feedback_loop.add_argument("--group-id", default="policy-controller-feedback-consumer")
    consume_domain_feedback_loop.add_argument("--timeout-seconds", type=float, default=5.0)
    consume_domain_feedback_loop.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="latest")
    consume_domain_feedback_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    consume_domain_feedback_loop.add_argument("--max-iterations", type=int)

    consume_seed_feedback = subparsers.add_parser(
        "consume-seed-feedback-once",
        help="Consume one Kafka Cleaner seed feedback event into policy state.",
    )
    add_kafka_args(consume_seed_feedback)
    add_seed_feedback_topic_args(consume_seed_feedback)
    consume_seed_feedback.add_argument("--group-id", default="policy-controller-seed-feedback-consumer")
    consume_seed_feedback.add_argument("--timeout-seconds", type=float, default=5.0)
    consume_seed_feedback.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="latest")

    consume_seed_feedback_loop = subparsers.add_parser(
        "consume-seed-feedback-loop",
        help="Continuously consume Kafka Cleaner seed feedback events into policy state.",
    )
    add_kafka_args(consume_seed_feedback_loop)
    add_seed_feedback_topic_args(consume_seed_feedback_loop)
    consume_seed_feedback_loop.add_argument("--group-id", default="policy-controller-seed-feedback-consumer")
    consume_seed_feedback_loop.add_argument("--timeout-seconds", type=float, default=5.0)
    consume_seed_feedback_loop.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="latest")
    consume_seed_feedback_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    consume_seed_feedback_loop.add_argument("--max-iterations", type=int)

    sync_seed = subparsers.add_parser(
        "sync-seed",
        help="Write one seed policy JSON to Frontier Redis.",
    )
    add_frontier_store_args(sync_seed)
    sync_seed.add_argument("--json", required=True, help="SeedPolicy JSON object.")
    sync_seed.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")

    due_once = subparsers.add_parser(
        "sync-due-seeds-once",
        help="Write due seed policies to Frontier Redis once.",
    )
    add_frontier_store_args(due_once)
    due_once.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    due_once.add_argument("--limit", type=int, default=100)

    due_loop = subparsers.add_parser(
        "sync-due-seeds-loop",
        help="Continuously write due seed policies to Frontier Redis.",
    )
    add_frontier_store_args(due_loop)
    due_loop.add_argument("--limit", type=int, default=100)
    due_loop.add_argument("--idle-sleep-seconds", type=float, default=5.0)
    due_loop.add_argument("--max-iterations", type=int)

    worker = subparsers.add_parser(
        "worker",
        help="Run domain feedback and due seed sync loops.",
    )
    add_kafka_args(worker)
    add_frontier_store_args(worker)
    worker.add_argument("--feedback-group-id", default="policy-controller-feedback-consumer")
    worker.add_argument("--feedback-timeout-seconds", type=float, default=5.0)
    worker.add_argument("--feedback-auto-offset-reset", choices=["earliest", "latest"], default="latest")
    worker.add_argument("--feedback-idle-sleep-seconds", type=float, default=1.0)
    add_seed_feedback_topic_args(worker)
    worker.add_argument("--seed-feedback-group-id", default="policy-controller-seed-feedback-consumer")
    worker.add_argument("--seed-feedback-timeout-seconds", type=float, default=5.0)
    worker.add_argument("--seed-feedback-auto-offset-reset", choices=["earliest", "latest"], default="latest")
    worker.add_argument("--seed-feedback-idle-sleep-seconds", type=float, default=1.0)
    worker.add_argument("--seed-limit", type=int, default=100)
    worker.add_argument("--seed-idle-sleep-seconds", type=float, default=5.0)
    worker.add_argument("--max-iterations", type=int)

    # liveness HTTP 端点,供 Dashboard 主动探测。--health-port<=0 时不启动。
    worker.add_argument("--health-host", default="0.0.0.0")
    worker.add_argument("--health-port", type=int, default=18083)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0

    store = _new_policy_store(args)
    controller = PolicyController(
        store,
        cleaner_interval_seconds=args.cleaner_interval_seconds,
        max_revisit_interval_seconds=args.max_revisit_interval_seconds,
    )
    # 注册seed
    if args.command == "register-seed":
        seed = controller.register_seed(
            args.url,
            revisit_interval_seconds=args.revisit_interval_seconds,
            now=args.now,
        )
        print(json.dumps(seed.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0

    if args.command == "set-default-domain-policy":
        policy = controller.set_default_domain_policy(
            weight=args.weight,
            qps=args.qps,
            token_bucket_cap=args.token_bucket_cap,
            now=args.now,
        )
        return _print_and_sync_domain_policy(args, policy, default_policy=True)

    if args.command == "set-domain-policy":
        policy = controller.set_domain_policy(
            args.domain,
            weight=args.weight,
            qps=args.qps,
            token_bucket_cap=args.token_bucket_cap,
            now=args.now,
        )
        return _print_and_sync_domain_policy(args, policy, default_policy=policy.domain == "*")

    if args.command == "due-seeds":
        seeds = controller.due_seeds(now=args.now, limit=args.limit)
        print(json.dumps([seed.to_dict() for seed in seeds], ensure_ascii=False, sort_keys=True))
        return 0

    if args.command == "apply-seed-feedback":
        feedback = SeedFreshnessFeedback(**json.loads(args.json))
        result = controller.apply_seed_freshness(feedback)
        print(
            json.dumps(
                {
                    "status": result.status,
                    "link_change_rate": result.link_change_rate,
                    "interval_seconds": result.interval_seconds,
                    "seed": result.seed.to_dict(),
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 0

    if args.command == "apply-domain-feedback":
        feedback = DomainQualityFeedback(**json.loads(args.json))
        result = controller.apply_domain_feedback(feedback)
        print(
            json.dumps(
                {
                    "status": result.status,
                    "policy": result.policy.to_dict(),
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 0

    if args.command == "consume-domain-feedback-once":
        handler = _new_domain_feedback_handler(args, controller)
        try:
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
        finally:
            handler.close()
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0 if result.status == "handled" else 1

    if args.command == "consume-domain-feedback-loop":
        return _consume_domain_feedback_loop(args, controller)

    if args.command == "consume-seed-feedback-once":
        handler = _new_seed_feedback_handler(args, controller)
        try:
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
        finally:
            handler.close()
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0 if result.status == "handled" else 1

    if args.command == "consume-seed-feedback-loop":
        return _consume_seed_feedback_loop(args, controller)

    if args.command == "sync-seed":
        seed = _seed_from_json(args.json)
        redis_writer = FrontierRedisWriter(
            _new_frontier_store(args.redis_url, args.redis_namespace)
        )
        result = redis_writer.sync_seed(seed, now=args.now)
        print(
            json.dumps(
                {
                    "status": result.status,
                    "frontier_status": result.frontier_status,
                    "seed": result.seed.to_dict(),
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 0

    if args.command == "sync-due-seeds-once":
        result = _sync_due_seeds_once(args, controller)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0

    if args.command == "sync-due-seeds-loop":
        return _sync_due_seeds_loop(args, controller)

    if args.command == "worker":
        return _worker(args, controller)

    parser.error(f"unsupported command: {args.command}")


def add_frontier_store_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--redis-namespace", default="webone:frontier")


def add_kafka_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--kafka-bootstrap", default="localhost:9092")
    parser.add_argument("--domain-feedback-topic", default="domain_feedback")


def add_seed_feedback_topic_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--seed-candidate-topic", default="cleaner_seed_candidate")
    parser.add_argument("--seed-freshness-topic", default="cleaner_seed_freshness")


def add_mysql_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--mysql-host", default=os.getenv("WEBONE_MYSQL_HOST", "127.0.0.1"))
    parser.add_argument("--mysql-port", type=int, default=int(os.getenv("WEBONE_MYSQL_PORT", "3306")))
    parser.add_argument("--mysql-user", default=os.getenv("WEBONE_MYSQL_USER", "webone"))
    parser.add_argument("--mysql-password", default=os.getenv("WEBONE_MYSQL_PASSWORD", ""))
    parser.add_argument(
        "--mysql-database",
        default=os.getenv("WEBONE_POLICY_MYSQL_DATABASE", "webone_policy"),
    )
    parser.add_argument(
        "--skip-schema-init",
        action="store_true",
        help="Do not run CREATE TABLE IF NOT EXISTS for the MySQL store.",
    )


def _new_policy_store(args: argparse.Namespace):
    from policy_controller.mysql_store import MySQLPolicyStore

    return MySQLPolicyStore.from_config(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_password,
        database=args.mysql_database,
        initialize_schema=not args.skip_schema_init,
    )


def _new_frontier_store(redis_url: str, redis_namespace: str):
    from frontier.store.redis import RedisFrontierStore

    return RedisFrontierStore(redis_url=redis_url, namespace=redis_namespace)


def _new_domain_feedback_handler(
    args: argparse.Namespace,
    controller: PolicyController,
) -> KafkaDomainFeedbackHandler:
    redis_writer = FrontierRedisWriter(_new_frontier_store(args.redis_url, args.redis_namespace))
    return KafkaDomainFeedbackHandler(
        controller,
        bootstrap_servers=args.kafka_bootstrap,
        topic=args.domain_feedback_topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
        redis_writer=redis_writer,
    )


def _new_seed_feedback_handler(
    args: argparse.Namespace,
    controller: PolicyController,
) -> KafkaSeedFeedbackHandler:
    return KafkaSeedFeedbackHandler(
        controller,
        bootstrap_servers=args.kafka_bootstrap,
        candidate_topic=args.seed_candidate_topic,
        freshness_topic=args.seed_freshness_topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
    )


def _print_and_sync_domain_policy(
    args: argparse.Namespace,
    policy: DomainPolicy,
    *,
    default_policy: bool,
) -> int:
    redis_writer = FrontierRedisWriter(
        _new_frontier_store(args.redis_url, args.redis_namespace)
    )
    try:
        redis_update = redis_writer.sync_domain_policy(policy)
    except Exception as exc:
        target = "default domain policy" if default_policy else f"domain policy {policy.domain}"
        print(
            json.dumps(
                {
                    "status": "redis_update_failed",
                    "mysql_saved": True,
                    "redis_updated": False,
                    "retry_required": True,
                    "message": (
                        f"{target} was saved to MySQL, but Redis was not updated; "
                        "rerun the same command to retry"
                    ),
                    "error": str(exc),
                    "policy": policy.to_dict(),
                    "redis_namespace": args.redis_namespace,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 1
    print(
        json.dumps(
            {
                "status": redis_update.status,
                "mysql_saved": True,
                "redis_updated": True,
                "retry_required": False,
                "policy": policy.to_dict(),
                "redis_namespace": args.redis_namespace,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )
    return 0


def _log_consume_retry(loop: str, result: Any) -> None:
    """记录一次可恢复的消费错误。

    consume_failed(broker/topic 层面,如 topic 暂不存在、broker 抖动、rebalance)
    和 invalid_message(单条坏消息)都不该打崩常驻 worker——控制面挂掉会中断整条
    反馈链路。这里只记日志并退避重试,和 Flink 侧"跳过坏消息不杀 job"保持一致。
    """
    print(
        json.dumps(
            {
                "status": "consume_retryable_error",
                "loop": loop,
                "result_status": result.status.value if hasattr(result.status, "value") else str(result.status),
                "error": result.error,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )


def _consume_domain_feedback_loop(args: argparse.Namespace, controller: PolicyController) -> int:
    handler = _new_domain_feedback_handler(args, controller)
    try:
        iteration = 0
        while _loop_should_continue(args, iteration):
            iteration += 1
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
            if result.status in {"invalid_message", "consume_failed"}:
                # 可恢复错误:记日志、退避后重试,不退出(否则整个 worker 会被拖垮)。
                _log_consume_retry("consume-domain-feedback-loop", result)
                _sleep_loop(args, args.idle_sleep_seconds)
                continue
            if result.status == "no_message":
                _sleep_loop(args, args.idle_sleep_seconds)
    finally:
        handler.close()

    return 0


def _consume_seed_feedback_loop(args: argparse.Namespace, controller: PolicyController) -> int:
    handler = _new_seed_feedback_handler(args, controller)
    try:
        iteration = 0
        while _loop_should_continue(args, iteration):
            iteration += 1
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
            if result.status in {"invalid_message", "consume_failed"}:
                # 可恢复错误:记日志、退避后重试,不退出(否则整个 worker 会被拖垮)。
                _log_consume_retry("consume-seed-feedback-loop", result)
                _sleep_loop(args, args.idle_sleep_seconds)
                continue
            if result.status == "no_message":
                _sleep_loop(args, args.idle_sleep_seconds)
    finally:
        handler.close()

    return 0


def _sync_due_seeds_once(args: argparse.Namespace, controller: PolicyController) -> dict[str, object]:
    now = getattr(args, "now", None)
    redis_updated_at = time.time() if now is None else now
    seeds = controller.due_seeds(now=redis_updated_at, limit=args.limit)
    redis_writer = FrontierRedisWriter(_new_frontier_store(args.redis_url, args.redis_namespace))
    results: list[RedisSeedWrite] = []
    revisit_scheduled_count = 0
    for seed in seeds:
        result = redis_writer.sync_seed(seed, now=redis_updated_at)
        results.append(result)
        if result.status not in {"enqueued", "already_scheduled"}:
            continue
        if controller.schedule_synced_seed(seed, synced_at=redis_updated_at):
            revisit_scheduled_count += 1
    return {
        "status": "handled",
        "due_count": len(seeds),
        "redis_updated_count": sum(1 for result in results if result.status == "enqueued"),
        "already_scheduled_count": sum(1 for result in results if result.status == "already_scheduled"),
        "revisit_scheduled_count": revisit_scheduled_count,
        "results": [
            {
                "status": result.status,
                "frontier_status": result.frontier_status,
                "seed": result.seed.to_dict(),
            }
            for result in results
        ],
    }


def _sync_due_seeds_loop(args: argparse.Namespace, controller: PolicyController) -> int:
    iteration = 0
    while _loop_should_continue(args, iteration):
        iteration += 1
        result = _sync_due_seeds_once(args, controller)
        if result["due_count"] == 0:
            _sleep_loop(args, args.idle_sleep_seconds)
    return 0


def _worker(args: argparse.Namespace, controller: PolicyController) -> int:
    health_port = getattr(args, "health_port", 0)
    if health_port and health_port > 0:
        start_liveness_server(args.health_host, health_port, service_name="policy-controller")
    failures: Queue[tuple[str, int | None, BaseException | None]] = Queue()
    stop_event = Event()
    threads = [
        _worker_thread(
            "consume-domain-feedback-loop",
            _consume_domain_feedback_loop,
            _worker_feedback_args(args, stop_event),
            controller,
            failures,
            stop_event,
        ),
        _worker_thread(
            "sync-due-seeds-loop",
            _sync_due_seeds_loop,
            _worker_seed_args(args, stop_event),
            controller,
            failures,
            stop_event,
        ),
        _worker_thread(
            "consume-seed-feedback-loop",
            _consume_seed_feedback_loop,
            _worker_seed_feedback_args(args, stop_event),
            controller,
            failures,
            stop_event,
        ),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    failed = False
    while not failures.empty():
        failed = True
        name, exit_code, exc = failures.get()
        print(
            json.dumps(
                {
                    "status": "worker_loop_failed",
                    "loop": name,
                    "exit_code": exit_code,
                    "error": str(exc) if exc is not None else None,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
    return 1 if failed else 0


def _worker_thread(
    name: str,
    target: Callable[[argparse.Namespace, PolicyController], int],
    args: argparse.Namespace,
    controller: PolicyController,
    failures: Queue[tuple[str, int | None, BaseException | None]],
    stop_event: Event,
) -> Thread:
    def run() -> None:
        try:
            exit_code = target(args, controller)
        except BaseException as exc:  # pragma: no cover - defensive worker boundary
            failures.put((name, None, exc))
            stop_event.set()
            return
        if exit_code != 0:
            failures.put((name, exit_code, None))
            stop_event.set()

    return Thread(target=run, name=f"policy-controller-{name}", daemon=False)


def _worker_feedback_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        kafka_bootstrap=args.kafka_bootstrap,
        domain_feedback_topic=args.domain_feedback_topic,
        group_id=args.feedback_group_id,
        timeout_seconds=args.feedback_timeout_seconds,
        auto_offset_reset=args.feedback_auto_offset_reset,
        idle_sleep_seconds=args.feedback_idle_sleep_seconds,
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_seed_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        limit=args.seed_limit,
        idle_sleep_seconds=args.seed_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_seed_feedback_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        kafka_bootstrap=args.kafka_bootstrap,
        seed_candidate_topic=args.seed_candidate_topic,
        seed_freshness_topic=args.seed_freshness_topic,
        group_id=args.seed_feedback_group_id,
        timeout_seconds=args.seed_feedback_timeout_seconds,
        auto_offset_reset=args.seed_feedback_auto_offset_reset,
        idle_sleep_seconds=args.seed_feedback_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _loop_should_continue(args: argparse.Namespace, completed_iterations: int) -> bool:
    stop_event = getattr(args, "stop_event", None)
    if stop_event is not None and stop_event.is_set():
        return False
    return args.max_iterations is None or completed_iterations < args.max_iterations


def _sleep_loop(args: argparse.Namespace, seconds: float) -> None:
    if seconds <= 0:
        return
    stop_event = getattr(args, "stop_event", None)
    if stop_event is None:
        time.sleep(seconds)
        return
    stop_event.wait(seconds)


def _seed_from_json(raw: str) -> SeedPolicy:
    return SeedPolicy(**json.loads(raw))


if __name__ == "__main__":
    raise SystemExit(main())
