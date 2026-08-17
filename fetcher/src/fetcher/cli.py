"""WebOne Fetcher 的命令行入口。"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
from pathlib import Path

from pydantic import ValidationError

from fetcher import __version__, register_builtin_backends
from fetcher.backend import UnknownBackendError, get_backend
from fetcher.crawl.config import load_crawl_plugin_router
from fetcher.kafka_worker import KafkaFetcherWorker
from fetcher.minio_storage import MinIORawStorage, MinIORawStorageConfig
from fetcher.models import CrawlRequest
from fetcher import observability as events
from fetcher.storage import RawStorage


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="webone-fetcher",
        description="Fetch web pages for the WebOne crawl pipeline.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    subparsers = parser.add_subparsers(dest="command")

    crawl = subparsers.add_parser("crawl", help="Fetch one or more URLs.")
    crawl.add_argument("--backend", default="crawlee", help="Fetcher backend name.")
    crawl.add_argument("--url", required=True, help="Single URL to fetch.")
    add_storage_args(crawl)

    worker = subparsers.add_parser("worker-once", help="Consume one Kafka fetch task and publish one crawl result.")
    add_worker_args(worker)

    batch = subparsers.add_parser(
        "worker-batch",
        help="Consume a batch of Kafka fetch tasks and fetch them concurrently.",
    )
    add_worker_args(batch)
    batch.add_argument("--batch-size", type=int, default=10)
    batch.add_argument("--concurrency", type=int, default=5)

    loop = subparsers.add_parser(
        "worker-loop",
        help="Continuously consume Kafka fetch tasks in concurrent batches.",
    )
    add_worker_args(loop)

    # 增加worker-loop相关参数
    #  每轮最多 claim 多少条 fetch_tasks
    loop.add_argument("--batch-size", type=int, default=10)
    #  每轮内部并发抓取数
    loop.add_argument("--concurrency", type=int, default=5)
    # 一轮处理到任务后，下一轮前 sleep 多久。默认 0，表示有任务时尽快继续。
    loop.add_argument("--interval-seconds", type=float, default=0.0)
    # 一轮没拿到任务时 sleep 多久。默认 1 秒，避免空转。
    loop.add_argument("--idle-sleep-seconds", type=float, default=1.0)
    # 最多循环几轮，主要用于测试和本地 smoke，生产一般不传。
    loop.add_argument("--max-iterations", type=int)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "crawl":
        return _crawl(args, parser)
    # 增加work-once，消费一条task
    if args.command == "worker-once":
        return _worker_once(args, parser)
    if args.command == "worker-batch":
        return _worker_batch(args, parser)
    if args.command == "worker-loop":
        return _worker_loop(args, parser)

    parser.print_help()
    return 0


def _crawl(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """执行单 URL crawl，并把结果写入 RawStorage。"""

    register_builtin_backends()
    try:
        request = CrawlRequest(url=args.url)
        backend = get_backend(args.backend)
    except (ValidationError, UnknownBackendError, ValueError) as exc:
        parser.error(str(exc))

    result = asyncio.run(backend.fetch(request))
    stored = build_raw_storage(args).write_result(result)

    status = result.metadata.status_code if result.metadata is not None else None
    events.crawl_command_completed(backend.name, result, stored)
    print(f"backend={backend.name}")
    print(f"success={str(result.success).lower()}")
    print(f"status_code={status}")
    print(f"metadata_path={stored.metadata_path}")
    if stored.body_path is not None:
        print(f"body_path={stored.body_path}")
    if result.error_message:
        print(f"error={result.error_message}")
    return 0 if result.success else 1


def _worker_once(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """消费一条 Kafka fetch_tasks，并发布 crawl_results。"""

    worker = new_worker(args, parser)
    try:
        result = worker.process_once(timeout_seconds=args.timeout_seconds)
    finally:
        worker.close()

    events.worker_once_completed(result, args.fetch_tasks_topic, args.crawl_results_topic)
    print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
    return 0 if result.status == "processed" else 1


def _worker_batch(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """消费一批 Kafka fetch_tasks，并在进程内并发抓取。"""

    worker = new_worker(args, parser)
    try:
        result = worker.process_batch(
            batch_size=args.batch_size,
            concurrency=args.concurrency,
            timeout_seconds=args.timeout_seconds,
        )
    finally:
        worker.close()

    print(json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True))
    return 0 if result.status in {"processed", "no_message"} else 1


def _worker_loop(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """持续消费 Kafka fetch_tasks；每轮复用 worker-batch 的批处理逻辑。"""

    worker = new_worker(args, parser)
    try:
        iteration = 0
        while args.max_iterations is None or iteration < args.max_iterations:
            iteration += 1
            result = worker.process_batch(
                batch_size=args.batch_size,
                concurrency=args.concurrency,
                timeout_seconds=args.timeout_seconds,
            )
            payload = result.to_dict()
            payload["iteration"] = iteration
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)

            if result.status not in {"processed", "partial_failed", "no_message"}:
                return 1
            sleep_seconds = args.idle_sleep_seconds if result.status == "no_message" else args.interval_seconds
            if sleep_seconds > 0:
                time.sleep(sleep_seconds)
        return 0
    finally:
        worker.close()


def new_worker(args: argparse.Namespace, parser: argparse.ArgumentParser) -> KafkaFetcherWorker:
    """按 CLI 参数构造 KafkaFetcherWorker。"""

    register_builtin_backends()
    try:
        backend = get_backend(args.backend)
    except (UnknownBackendError, ValueError) as exc:
        parser.error(str(exc))

    return KafkaFetcherWorker(
        backend=backend,
        raw_storage=build_raw_storage(args),
        bootstrap_servers=args.kafka_bootstrap,
        fetch_tasks_topic=args.fetch_tasks_topic,
        crawl_results_topic=args.crawl_results_topic,
        group_id=args.group_id,
        client_id=args.client_id,
        fetch_timeout_seconds=args.fetch_timeout_seconds,
        playwright_concurrency=args.playwright_concurrency,
        crawl_plugin_router=load_crawl_plugin_router(args.crawl_plugin_config),
    )


def add_worker_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--backend", default=_env("WEBONE_FETCHER_BACKEND", "aiohttp"), help="Fetcher backend name.")
    add_storage_args(parser)
    parser.add_argument("--kafka-bootstrap", default=_env("WEBONE_KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--fetch-tasks-topic", default=_env("WEBONE_FETCH_TASKS_TOPIC", "fetch_tasks"))
    parser.add_argument("--crawl-results-topic", default=_env("WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results"))
    parser.add_argument("--group-id", default=_env("WEBONE_FETCHER_GROUP_ID", "webone-fetcher-worker"))
    parser.add_argument("--client-id", default=_env("WEBONE_FETCHER_CLIENT_ID", "webone-fetcher-worker-cli"))
    parser.add_argument("--crawl-plugin-config", default=os.getenv("WEBONE_CRAWL_PLUGIN_CONFIG"))
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=_env_float("WEBONE_FETCHER_TIMEOUT_SECONDS", 5.0),
        help="Kafka poll timeout while waiting for fetch_tasks messages.",
    )
    parser.add_argument(
        "--fetch-timeout-seconds",
        type=float,
        default=_env_float("WEBONE_FETCH_TIMEOUT_SECONDS", 10.0),
        help="Total deadline for fetching and rendering one page.",
    )
    parser.add_argument(
        "--playwright-concurrency",
        type=int,
        default=_env_int("WEBONE_PLAYWRIGHT_CONCURRENCY", 2),
        help="Maximum number of concurrent Playwright pages.",
    )


def add_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--storage",
        choices=["local", "minio"],
        default=_env("WEBONE_STORAGE_BACKEND", "local"),
        help="Raw storage backend.",
    )
    parser.add_argument(
        "--out",
        default=_env("WEBONE_RAW_STORAGE_PATH", "data/raw"),
        help="Raw storage output directory for local storage.",
    )
    parser.add_argument(
        "--minio-endpoint",
        default=_env_any(("WEBONE_OBJECT_ENDPOINT", "WEBONE_MINIO_ENDPOINT"), "localhost:9000"),
    )
    parser.add_argument(
        "--minio-access-key",
        default=_env_any(("WEBONE_OBJECT_ACCESS_KEY", "WEBONE_MINIO_ACCESS_KEY"), "webone"),
    )
    parser.add_argument(
        "--minio-secret-key",
        default=_env_any(("WEBONE_OBJECT_SECRET_KEY", "WEBONE_MINIO_SECRET_KEY"), ""),
    )
    parser.add_argument(
        "--minio-bucket",
        default=_env_any(("WEBONE_OBJECT_BUCKET", "WEBONE_MINIO_BUCKET"), "webone"),
    )
    parser.add_argument(
        "--minio-root-prefix",
        default=_env_any(("WEBONE_OBJECT_ROOT_PREFIX", "WEBONE_MINIO_ROOT_PREFIX"), "raw"),
    )
    parser.add_argument(
        "--minio-secure",
        action=argparse.BooleanOptionalAction,
        default=_env_bool_any(("WEBONE_OBJECT_SECURE", "WEBONE_MINIO_SECURE"), False),
    )


def build_raw_storage(args: argparse.Namespace):
    """Build the configured raw storage backend."""

    if args.storage == "local":
        return RawStorage(Path(args.out))
    if args.storage == "minio":
        if not args.minio_secret_key:
            raise ValueError("minio storage requires WEBONE_OBJECT_SECRET_KEY or --minio-secret-key")
        return MinIORawStorage(
            MinIORawStorageConfig(
                endpoint=args.minio_endpoint,
                access_key=args.minio_access_key,
                secret_key=args.minio_secret_key,
                bucket=args.minio_bucket,
                secure=args.minio_secure,
                root_prefix=args.minio_root_prefix,
            )
        )
    raise ValueError(f"unsupported storage backend: {args.storage}")


def _env(name: str, default: str) -> str:
    return os.getenv(name) or default


def _env_any(names: tuple[str, ...], default: str) -> str:
    for name in names:
        value = os.getenv(name)
        if value:
            return value
    return default


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return float(value)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def _env_bool_any(names: tuple[str, ...], default: bool) -> bool:
    for name in names:
        value = os.getenv(name)
        if value:
            return value.lower() in {"1", "true", "yes", "on"}
    return default


if __name__ == "__main__":
    raise SystemExit(main())
