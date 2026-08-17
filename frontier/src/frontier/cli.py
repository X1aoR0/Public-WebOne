"""WebOne Frontier 辅助工具的命令行入口。"""

from __future__ import annotations

import argparse
import json
import os
from queue import Queue
from threading import Event, Thread
import time
from typing import Callable

from frontier import __version__
from frontier.health import start_liveness_server
from frontier.kafka.dispatcher import KafkaTaskDispatcher, KafkaTaskQueueDepth
from frontier.kafka.result_handler import KafkaResultHandler
from frontier.url import normalize_url
from frontier import observability as events
from frontier.store.redis import RedisFrontierStore
from frontier.scheduler import FrontierScheduler, HostScopePolicy


def build_parser() -> argparse.ArgumentParser:
    """构建 CLI 参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="webone-frontier",
        description="Normalize and schedule URLs for the WebOne crawl pipeline.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    subparsers = parser.add_subparsers(dest="command")

    add_url_commands(subparsers)
    add_scheduler_commands(subparsers)
    add_domain_policy_commands(subparsers)
    add_kafka_commands(subparsers)
    add_maintenance_commands(subparsers)
    add_worker_commands(subparsers)

    return parser


def add_url_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册 URL normalize 和 submit 命令。"""
    normalize = subparsers.add_parser("normalize", help="Normalize a single URL.")
    normalize.add_argument("url", help="URL to normalize.")

    submit = subparsers.add_parser("submit", help="Submit one URL into Redis Frontier.")
    add_frontier_store_args(submit)
    submit.add_argument("--url", required=True, help="Seed URL to submit.")
    submit.add_argument(
        "--next-fetch-at",
        type=float,
        help="Earliest Unix timestamp in seconds when this URL may be dispatched.",
    )


def add_scheduler_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册调度队列推进和唤醒命令。"""
    promote = subparsers.add_parser(
        "promote-due-once",
        help="Promote due delayed URLs into the current ready queue.",
    )
    add_frontier_store_args(promote)
    promote.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    promote.add_argument("--limit", type=int, default=100)

    promote_loop = subparsers.add_parser(
        "promote-due-loop",
        help="Continuously promote due delayed URLs into the current ready queue.",
    )
    add_frontier_store_args(promote_loop)
    promote_loop.add_argument("--limit", type=int, default=100)
    promote_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    promote_loop.add_argument("--max-iterations", type=int)

    wake = subparsers.add_parser(
        "wake-domain-once",
        help="Wake domains whose token bucket is eligible again.",
    )
    add_frontier_store_args(wake)
    wake.add_argument("--now", type=float, help="Unix timestamp in seconds; defaults to current time.")
    wake.add_argument("--limit", type=int, default=100)

    wake_loop = subparsers.add_parser(
        "wake-domain-loop",
        help="Continuously wake token-ready domains.",
    )
    add_frontier_store_args(wake_loop)
    wake_loop.add_argument("--limit", type=int, default=100)
    wake_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    wake_loop.add_argument("--max-iterations", type=int)


def add_domain_policy_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册 domain 权重和 Token Bucket 策略命令。"""
    set_weight = subparsers.add_parser(
        "set-domain-weight",
        help="Set one domain's strict scheduling priority; larger weights dispatch first.",
    )
    add_frontier_store_args(set_weight)
    set_weight.add_argument("--domain", required=True)
    set_weight.add_argument("--weight", required=True, type=float)

    set_rate = subparsers.add_parser(
        "set-domain-rate",
        help="Set one domain's token bucket rate limit.",
    )
    add_frontier_store_args(set_rate)
    set_rate.add_argument("--domain", required=True)
    set_rate.add_argument("--qps", required=True, type=float)
    set_rate.add_argument("--token-bucket-cap", required=True, type=float)


def add_kafka_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册 Kafka fetch_tasks 派发和 crawl_results 消费命令。"""
    dispatch = subparsers.add_parser("dispatch-once", help="Dispatch one ready URL to Kafka fetch_tasks.")
    add_frontier_store_args(dispatch)
    add_kafka_args(dispatch)
    dispatch.add_argument("--dispatcher-id", default="frontier-cli-dispatcher")

    dispatch_loop = subparsers.add_parser(
        "dispatch-loop",
        help="Continuously dispatch ready URLs to Kafka fetch_tasks.",
    )
    add_frontier_store_args(dispatch_loop)
    add_kafka_args(dispatch_loop)

    dispatch_loop.add_argument("--dispatcher-id", default="frontier-cli-dispatcher")
    dispatch_loop.add_argument("--fetcher-group-id", default="webone-fetcher-worker")
    dispatch_loop.add_argument("--pending-target", type=int, default=12)
    dispatch_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    dispatch_loop.add_argument("--max-iterations", type=int)

    consume = subparsers.add_parser("consume-result-once", help="Consume one Kafka crawl_results message.")
    add_frontier_store_args(consume)
    add_kafka_args(consume)
    consume.add_argument("--group-id", default="frontier-cli-result-consumer")
    consume.add_argument("--timeout-seconds", type=float, default=5.0)
    consume.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="earliest")
    consume.add_argument("--result-max-retries", type=int, default=3)

    consume_loop = subparsers.add_parser(
        "consume-result-loop",
        help="Continuously consume Kafka crawl_results messages.",
    )
    add_frontier_store_args(consume_loop)
    add_kafka_args(consume_loop)
    consume_loop.add_argument("--group-id", default="frontier-cli-result-consumer")
    consume_loop.add_argument("--timeout-seconds", type=float, default=5.0)
    consume_loop.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="earliest")
    consume_loop.add_argument("--result-max-retries", type=int, default=3)
    consume_loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    consume_loop.add_argument("--max-iterations", type=int)


def add_maintenance_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册 Frontier 维护命令。"""
    reclaim = subparsers.add_parser("reclaim-once", help="Reclaim expired dispatched tasks back to Frontier.")
    add_frontier_store_args(reclaim)
    reclaim.add_argument(
        "--timeout-seconds",
        "--lease-seconds",
        dest="timeout_seconds",
        type=int,
        default=300,
        help="Seconds a task may stay DISPATCHED before reclaim.",
    )
    reclaim.add_argument("--max-retries", type=int, default=3)

    reclaim_loop = subparsers.add_parser(
        "reclaim-loop",
        help="Continuously reclaim expired dispatched tasks back to Frontier.",
    )
    add_frontier_store_args(reclaim_loop)
    reclaim_loop.add_argument(
        "--timeout-seconds",
        "--lease-seconds",
        dest="timeout_seconds",
        type=int,
        default=300,
        help="Seconds a task may stay DISPATCHED before reclaim.",
    )
    reclaim_loop.add_argument("--max-retries", type=int, default=3)
    reclaim_loop.add_argument("--interval-seconds", type=float, default=10.0)
    reclaim_loop.add_argument("--max-iterations", type=int)


def add_worker_commands(subparsers: argparse._SubParsersAction) -> None:
    """注册 Frontier worker 编排命令。"""
    worker = subparsers.add_parser("worker", help="Run all Frontier scheduler loops in one process.")
    add_frontier_store_args(worker)
    add_kafka_args(worker)
    worker.add_argument("--max-iterations", type=int)

    worker.add_argument("--promote-limit", type=int, default=100)
    worker.add_argument("--promote-idle-sleep-seconds", type=float, default=1.0)
    worker.add_argument("--wake-limit", type=int, default=100)
    worker.add_argument("--wake-idle-sleep-seconds", type=float, default=1.0)

    worker.add_argument("--dispatcher-id", default="frontier-worker-dispatcher")
    worker.add_argument("--fetcher-group-id", default="webone-fetcher-worker")
    worker.add_argument("--dispatch-pending-target", type=int, default=12)
    worker.add_argument("--dispatch-idle-sleep-seconds", type=float, default=1.0)

    worker.add_argument("--result-group-id", default="frontier-worker-result-consumer")
    worker.add_argument("--result-timeout-seconds", type=float, default=5.0)
    worker.add_argument("--result-auto-offset-reset", choices=["earliest", "latest"], default="earliest")
    worker.add_argument("--result-max-retries", type=int, default=3)
    worker.add_argument("--result-idle-sleep-seconds", type=float, default=1.0)

    worker.add_argument(
        "--reclaim-timeout-seconds",
        "--reclaim-lease-seconds",
        dest="reclaim_timeout_seconds",
        type=int,
        default=300,
        help="Seconds a task may stay DISPATCHED before reclaim.",
    )
    worker.add_argument("--reclaim-max-retries", type=int, default=3)
    worker.add_argument("--reclaim-interval-seconds", type=float, default=10.0)

    # Liveness HTTP 端点供 Dashboard 主动探测。--health-port<=0 时不启动。
    worker.add_argument("--health-host", default="0.0.0.0")
    worker.add_argument("--health-port", type=int, default=18082)


def main(argv: list[str] | None = None) -> int:
    """执行 CLI 命令并返回进程退出码。"""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "normalize":
        result = normalize_url(args.url)
        events.normalize_url_completed(result)
        # CLI 输出稳定 JSON，方便后续 shell 管道或集成测试消费。
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 1 if result.rejected else 0
    if args.command == "submit":
        scheduler = new_scheduler(args)
        result = scheduler.submit(
            args.url,
            next_fetch_at=args.next_fetch_at,
        )
        events.submit_url_completed(result, args.redis_namespace)
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0 if result.task is not None else 1
    if args.command == "promote-due-once":
        scheduler = new_scheduler(args)
        result = scheduler.promote_due_urls(now=args.now, limit=args.limit)
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "promote-due-loop":
        return _promote_due_loop(args)
    if args.command == "set-domain-weight":
        scheduler = new_scheduler(args)
        scheduler.set_domain_weight(args.domain, args.weight)
        print(
            json.dumps(
                {"domain": args.domain, "weight": args.weight},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 0
    if args.command == "set-domain-rate":
        scheduler = new_scheduler(args)
        scheduler.set_domain_rate(args.domain, args.qps, args.token_bucket_cap)
        print(
            json.dumps(
                {"domain": args.domain, "qps": args.qps, "token_bucket_cap": args.token_bucket_cap},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
        return 0
    if args.command == "wake-domain-once":
        scheduler = new_scheduler(args)
        result = scheduler.wake_due_domains(now=args.now, limit=args.limit)
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "wake-domain-loop":
        return _wake_domain_loop(args)
    if args.command == "dispatch-once":
        scheduler = new_scheduler(args)
        dispatcher = KafkaTaskDispatcher(
            scheduler=scheduler,
            bootstrap_servers=args.kafka_bootstrap,
            topic=args.fetch_tasks_topic,
        )
        result = dispatcher.dispatch_one(args.dispatcher_id)
        events.dispatch_once_completed(result, args.dispatcher_id)
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0 if result.status == "dispatched" else 1
    if args.command == "dispatch-loop":
        return _dispatch_loop(args)
    if args.command == "consume-result-once":
        scheduler = new_scheduler(args)
        handler = KafkaResultHandler(
            scheduler=scheduler,
            bootstrap_servers=args.kafka_bootstrap,
            topic=args.crawl_results_topic,
            group_id=args.group_id,
            auto_offset_reset=args.auto_offset_reset,
        )
        try:
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
        finally:
            handler.close()
        events.consume_result_once_completed(result)
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0 if result.status == "handled" else 1
    if args.command == "consume-result-loop":
        return _consume_result_loop(args)
    if args.command == "reclaim-once":
        scheduler = new_scheduler(args)
        result = scheduler.reclaim_expired_dispatched(
            timeout_seconds=args.timeout_seconds,
            max_retries=args.max_retries,
        )
        print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
        return 0
    if args.command == "reclaim-loop":
        return _reclaim_loop(args)
    if args.command == "worker":
        return _worker(args)

    parser.print_help()
    return 0


def add_frontier_store_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--redis-url", default=os.getenv("WEBONE_REDIS_URL", "redis://localhost:6379/0"))
    parser.add_argument("--redis-namespace", default=os.getenv("WEBONE_REDIS_NAMESPACE", "webone:frontier"))
    add_host_scope_args(parser)


def add_host_scope_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--target-host",
        action="append",
        default=[],
        help="Preferred crawl host. Can be passed multiple times; subdomains match by default.",
    )
    parser.add_argument("--no-target-subdomains", action="store_true")
    parser.add_argument("--target-domain-weight", type=float, default=3.0)
    parser.add_argument("--external-domain-weight", type=float, default=0.1)
    parser.add_argument("--target-qps", type=float)
    parser.add_argument("--target-token-bucket-cap", type=float)
    parser.add_argument("--external-qps", type=float, default=0.2)
    parser.add_argument("--external-token-bucket-cap", type=float, default=1.0)


def add_kafka_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--kafka-bootstrap", default=os.getenv("WEBONE_KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--fetch-tasks-topic", default=os.getenv("WEBONE_FETCH_TASKS_TOPIC", "fetch_tasks"))
    parser.add_argument("--crawl-results-topic", default=os.getenv("WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results"))


def _dispatch_loop(args: argparse.Namespace) -> int:
    """把固定 Fetcher group 的 Kafka pending 队列补到目标深度。"""
    if args.pending_target < 1:
        raise ValueError("pending_target must be greater than zero")
    scheduler = new_scheduler(args)
    dispatcher = KafkaTaskDispatcher(
        scheduler=scheduler,
        bootstrap_servers=args.kafka_bootstrap,
        topic=args.fetch_tasks_topic,
    )
    queue_depth = KafkaTaskQueueDepth(
        bootstrap_servers=args.kafka_bootstrap,
        topic=args.fetch_tasks_topic,
        group_id=args.fetcher_group_id,
    )

    try:
        iteration = 0
        while _loop_should_continue(args, iteration):
            iteration += 1
            dispatch_count = max(args.pending_target - queue_depth.pending_count(), 0)
            if dispatch_count == 0:
                _sleep_loop(args, args.idle_sleep_seconds)
                continue

            last_status = None
            for _ in range(dispatch_count):
                result = dispatcher.dispatch_one(args.dispatcher_id)
                last_status = result.status
                events.dispatch_loop_iteration(result, args.dispatcher_id, iteration)
                if result.status == "produce_failed":
                    return 1
                if result.status == "no_task":
                    break
            if last_status == "no_task":
                _sleep_loop(args, args.idle_sleep_seconds)
    finally:
        queue_depth.close()

    return 0


def _promote_due_loop(args: argparse.Namespace) -> int:
    """持续提升到期 URL；空批次时等待，非空批次立即继续清空 backlog。"""
    scheduler = new_scheduler(args)
    iteration = 0
    while _loop_should_continue(args, iteration):
        iteration += 1
        result = scheduler.promote_due_urls(limit=args.limit)
        events.promote_due_loop_iteration(result, iteration)

        if not result.promoted_tasks:
            _sleep_loop(args, args.idle_sleep_seconds)

    return 0


def _wake_domain_loop(args: argparse.Namespace) -> int:
    """持续唤醒 token 已恢复的 domain；空批次时等待。"""
    scheduler = new_scheduler(args)
    iteration = 0
    while _loop_should_continue(args, iteration):
        iteration += 1
        result = scheduler.wake_due_domains(limit=args.limit)
        events.wake_domain_loop_iteration(result, iteration)

        if not result.woken_domains:
            _sleep_loop(args, args.idle_sleep_seconds)

    return 0


def _consume_result_loop(args: argparse.Namespace) -> int:
    """持续消费 crawl_results；空 poll 时等待，消费错误时 fail-fast。"""
    scheduler = new_scheduler(args)
    handler = KafkaResultHandler(
        scheduler=scheduler,
        bootstrap_servers=args.kafka_bootstrap,
        topic=args.crawl_results_topic,
        group_id=args.group_id,
        auto_offset_reset=args.auto_offset_reset,
    )
    try:
        iteration = 0
        while _loop_should_continue(args, iteration):
            iteration += 1
            result = handler.poll_once(timeout_seconds=args.timeout_seconds)
            events.consume_result_loop_iteration(result, iteration)

            if result.status == "consume_failed":
                return 1
            if result.status == "no_message":
                _sleep_loop(args, args.idle_sleep_seconds)
    finally:
        handler.close()

    return 0


def _reclaim_loop(args: argparse.Namespace) -> int:
    """周期性回收超时 DISPATCHED 任务。"""
    scheduler = new_scheduler(args)
    iteration = 0
    while _loop_should_continue(args, iteration):
        iteration += 1
        result = scheduler.reclaim_expired_dispatched(
            timeout_seconds=args.timeout_seconds,
            max_retries=args.max_retries,
        )
        events.reclaim_loop_iteration(result, iteration)

        _sleep_loop(args, args.interval_seconds)

    return 0


def _worker(args: argparse.Namespace) -> int:
    """并发运行 Frontier 的常驻 loop；任一失败则 worker 失败退出。"""
    health_port = getattr(args, "health_port", 0)
    if health_port and health_port > 0:
        start_liveness_server(args.health_host, health_port, service_name="frontier")
    failures: Queue[tuple[str, int | None, BaseException | None]] = Queue()
    stop_event = Event()
    threads = [
        _worker_thread("promote-due-loop", _promote_due_loop, _worker_promote_args(args, stop_event), failures, stop_event),
        _worker_thread("wake-domain-loop", _wake_domain_loop, _worker_wake_args(args, stop_event), failures, stop_event),
        _worker_thread("dispatch-loop", _dispatch_loop, _worker_dispatch_args(args, stop_event), failures, stop_event),
        _worker_thread("consume-result-loop", _consume_result_loop, _worker_consume_args(args, stop_event), failures, stop_event),
        _worker_thread("reclaim-loop", _reclaim_loop, _worker_reclaim_args(args, stop_event), failures, stop_event),
    ]
    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    failed = False
    while not failures.empty():
        failed = True
        name, exit_code, exc = failures.get()
        events.frontier_worker_loop_failed(name, exit_code, exc)
    return 1 if failed else 0


def _worker_thread(
    name: str,
    target: Callable[[argparse.Namespace], int],
    args: argparse.Namespace,
    failures: Queue[tuple[str, int | None, BaseException | None]],
    stop_event: Event,
) -> Thread:
    def run() -> None:
        try:
            exit_code = target(args)
        except BaseException as exc:  # pragma: no cover - defensive fail-fast boundary
            failures.put((name, None, exc))
            stop_event.set()
            return
        if exit_code != 0:
            failures.put((name, exit_code, None))
            stop_event.set()

    return Thread(target=run, name=f"frontier-{name}", daemon=False)


def _worker_promote_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        **_host_scope_arg_values(args),
        limit=args.promote_limit,
        idle_sleep_seconds=args.promote_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_wake_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        **_host_scope_arg_values(args),
        limit=args.wake_limit,
        idle_sleep_seconds=args.wake_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_dispatch_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        **_host_scope_arg_values(args),
        kafka_bootstrap=args.kafka_bootstrap,
        fetch_tasks_topic=args.fetch_tasks_topic,
        dispatcher_id=args.dispatcher_id,
        fetcher_group_id=args.fetcher_group_id,
        pending_target=args.dispatch_pending_target,
        idle_sleep_seconds=args.dispatch_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_consume_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        **_host_scope_arg_values(args),
        kafka_bootstrap=args.kafka_bootstrap,
        crawl_results_topic=args.crawl_results_topic,
        group_id=args.result_group_id,
        timeout_seconds=args.result_timeout_seconds,
        auto_offset_reset=args.result_auto_offset_reset,
        result_max_retries=args.result_max_retries,
        idle_sleep_seconds=args.result_idle_sleep_seconds,
        max_iterations=args.max_iterations,
        stop_event=stop_event,
    )


def _worker_reclaim_args(args: argparse.Namespace, stop_event: Event) -> argparse.Namespace:
    return argparse.Namespace(
        redis_url=args.redis_url,
        redis_namespace=args.redis_namespace,
        **_host_scope_arg_values(args),
        timeout_seconds=args.reclaim_timeout_seconds,
        max_retries=args.reclaim_max_retries,
        interval_seconds=args.reclaim_interval_seconds,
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


def new_scheduler(args: argparse.Namespace) -> FrontierScheduler:
    store = RedisFrontierStore(redis_url=args.redis_url, namespace=args.redis_namespace)
    return FrontierScheduler(
        store=store,
        host_scope_policy=_host_scope_policy(args),
        result_max_retries=getattr(args, "result_max_retries", 3),
    )


def _host_scope_policy(args: argparse.Namespace) -> HostScopePolicy:
    return HostScopePolicy(
        target_hosts=tuple(getattr(args, "target_host", ())),
        target_domain_weight=getattr(args, "target_domain_weight", 3.0),
        external_domain_weight=getattr(args, "external_domain_weight", 0.1),
        target_qps=getattr(args, "target_qps", None),
        target_token_bucket_cap=getattr(args, "target_token_bucket_cap", None),
        external_qps=getattr(args, "external_qps", 0.2),
        external_token_bucket_cap=getattr(args, "external_token_bucket_cap", 1.0),
        include_subdomains=not getattr(args, "no_target_subdomains", False),
    )


def _host_scope_arg_values(args: argparse.Namespace) -> dict[str, object]:
    return {
        "target_host": getattr(args, "target_host", []),
        "no_target_subdomains": getattr(args, "no_target_subdomains", False),
        "target_domain_weight": getattr(args, "target_domain_weight", 3.0),
        "external_domain_weight": getattr(args, "external_domain_weight", 0.1),
        "target_qps": getattr(args, "target_qps", None),
        "target_token_bucket_cap": getattr(args, "target_token_bucket_cap", None),
        "external_qps": getattr(args, "external_qps", 0.2),
        "external_token_bucket_cap": getattr(args, "external_token_bucket_cap", 1.0),
    }


if __name__ == "__main__":
    raise SystemExit(main())
