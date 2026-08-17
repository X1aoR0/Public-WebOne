#!/usr/bin/env python3
"""Run a local WebOne Frontier -> Fetcher -> Frontier smoke flow."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.request import urlopen

from confluent_kafka.admin import AdminClient

# 该脚本负责跑通整条frontier 到 fetcher 爬取mock-site的链路

ROOT = Path(__file__).resolve().parents[1]
# 这个脚本放在仓库根的 tools/ 下，不安装包也能直接运行。
# 因此这里把本地源码目录插入 sys.path，避免要求先 pip install -e。
for path in (
    ROOT / "frontier" / "src",
    ROOT / "fetcher" / "src",
):
    sys.path.insert(0, str(path))

from fetcher.backends import register_builtin_backends  # noqa: E402
from fetcher.backend import get_backend  # noqa: E402
from fetcher.kafka_worker import KafkaFetcherWorker, WorkerProcessStatus  # noqa: E402
from fetcher.storage import RawStorage  # noqa: E402
from frontier.kafka.dispatcher import DispatchStatus, KafkaTaskDispatcher  # noqa: E402
from frontier.kafka.result_handler import KafkaResultHandler, KafkaResultStatus  # noqa: E402
from frontier.scheduler import FrontierScheduler  # noqa: E402
from frontier.store.redis import RedisFrontierStore  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.serve_mock_site:
        serve_mock_site(args.mock_site_addr)
        return 0

    if args.cleanup_env:
        cleanup_env(args.redis_url, args.kafka_bootstrap, args.mock_site_addr)
        return 0

    # 每次 smoke 使用独立 ID，避免 Redis key 冲突。
    # 默认也会创建独立 Kafka topic，避免共享 topic 的历史消息干扰。
    smoke_id = uuid.uuid4().hex
    # Redis key前缀，避免污染真实key
    namespace = f"webone:smoke:{smoke_id}"
    fetch_tasks_topic = args.fetch_tasks_topic or f"fetch_tasks_smoke_{smoke_id}"
    crawl_results_topic = args.crawl_results_topic or f"crawl_results_smoke_{smoke_id}"
    out_dir = Path(args.out).resolve()
    mock_site = MockSiteProcess(args.mock_site_addr)

    try:
        # 默认启动mock-site
        # MOCK_SITE_ADDR=:18080 go run ./cmd/mock-site
        if args.start_mock_site:
            mock_site.start()
        wait_for_http(f"{args.mock_site_base_url}/healthz", timeout_seconds=args.wait_seconds)

        # Redis namespace 只给本次 smoke 使用。默认 finally 会清理这批 key。
        store = RedisFrontierStore(redis_url=args.redis_url, namespace=namespace)
        store.ping()
        scheduler = FrontierScheduler(store=store)

        # seed path 支持 {smoke_id} 占位。默认静态页带 tracking 参数，顺手覆盖 normalization:
        # smoke_id 会保留，utm_source 和 fragment 会被 Frontier 去掉。
        seed_path = args.seed_path.format(smoke_id=smoke_id)
        seed_url = join_url(args.mock_site_base_url, seed_path)
        submitted = scheduler.submit(seed_url)
        require(submitted.task is not None, "seed URL was not enqueued")
        print(f"submitted normalized_url={submitted.task.normalized_url}")

        # 派发任务到Kafka里
        dispatcher = KafkaTaskDispatcher(
            scheduler=scheduler,
            bootstrap_servers=args.kafka_bootstrap,
            topic=fetch_tasks_topic,
        )
        dispatched = dispatcher.dispatch_one(args.dispatcher_id)
        require(dispatched.status is DispatchStatus.DISPATCHED, f"dispatch failed: {dispatched}")
        require(dispatched.dispatched_task is not None, "dispatch returned no task")
        print(f"dispatched task_id={dispatched.dispatched_task.task_id}")

        # Fetcher worker 使用真实 backend 和 RawStorage，验证的不只是 Kafka 消息，
        # 也包括 HTTP 抓取、链接抽取和原始数据落盘。
        register_builtin_backends()
        backend = get_backend(args.backend)
        worker = KafkaFetcherWorker(
            backend=backend,
            raw_storage=RawStorage(out_dir),
            bootstrap_servers=args.kafka_bootstrap,
            fetch_tasks_topic=fetch_tasks_topic,
            crawl_results_topic=crawl_results_topic,
            group_id=f"webone-smoke-fetcher-{smoke_id}",
            client_id=f"webone-smoke-fetcher-{smoke_id}",
        )
        try:
            worker_result = poll_worker_until_processed(
                worker,
                expected_url_hash=dispatched.dispatched_task.task.url_hash,
                timeout_seconds=args.wait_seconds,
            )
        finally:
            worker.close()

        require(worker_result.status is WorkerProcessStatus.PROCESSED, f"worker failed: {worker_result}")
        require(worker_result.crawl_result is not None, "worker did not produce crawl result")
        require(
            worker_result.crawl_result.status_code == args.expect_status_code,
            f"status_code={worker_result.crawl_result.status_code}, want {args.expect_status_code}",
        )
        print(f"fetched status_code={worker_result.crawl_result.status_code}")

        # 消费crawl_results
        result_handler = KafkaResultHandler(
            scheduler=scheduler,
            bootstrap_servers=args.kafka_bootstrap,
            topic=crawl_results_topic,
            group_id=f"webone-smoke-result-{smoke_id}",
        )
        try:
            handled = poll_result_until_handled(
                result_handler,
                expected_url_hash=dispatched.dispatched_task.task.url_hash,
                timeout_seconds=args.wait_seconds,
            )
        finally:
            result_handler.close()
        require(handled.status is KafkaResultStatus.HANDLED, f"result handler failed: {handled}")
        require(handled.handling is not None and handled.handling.task is not None, "result handler returned no task")
        require(
            handled.handling.task.status == args.expect_frontier_status,
            f"frontier_status={handled.handling.task.status}, want {args.expect_frontier_status}",
        )
        print(f"recorded frontier_status={handled.handling.task.status}")

        # 静态页会抽出新链接；rate-limit 这类错误场景则不会有新链接。
        # 用 --expect-next-link 控制是否验证 links 回流 READY queue。
        next_task = scheduler.next_task()
        if args.expect_next_link:
            require(next_task is not None, "expected extracted link to be enqueued")
            print(f"next_link normalized_url={next_task.normalized_url}")
        else:
            print("next_link skipped")

        if args.print_summary:
            print(
                json.dumps(
                    {
                        "smoke_id": smoke_id,
                        "fetch_tasks_topic": fetch_tasks_topic,
                        "crawl_results_topic": crawl_results_topic,
                        "seed_url": seed_url,
                        "stored_metadata": worker_result.crawl_result.metadata_path,
                        "stored_body": worker_result.crawl_result.body_path,
                        "next_link": next_task.normalized_url if next_task is not None else None,
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                )
            )
        return 0
    finally:
        # 默认清理 Redis 中本次 smoke 的 namespace，并删除本次创建的临时 Kafka topic。
        # 如果调用方显式指定共享 topic，脚本仍会靠 smoke_id/url_hash 过滤历史消息。
        if not args.keep_redis_keys:
            try:
                store.clear_namespace()
            except Exception:
                pass
        mock_site.stop()
        if not args.keep_kafka_topics:
            delete_topics(args.kafka_bootstrap, [fetch_tasks_topic, crawl_results_topic])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run local WebOne smoke flow.")
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--kafka-bootstrap", default="localhost:9092")
    parser.add_argument("--fetch-tasks-topic", default=None)
    parser.add_argument("--crawl-results-topic", default=None)
    parser.add_argument("--dispatcher-id", default="local-smoke-dispatcher")
    parser.add_argument("--backend", default="aiohttp")
    parser.add_argument("--out", default="data/smoke/raw")
    parser.add_argument("--seed-path", default="/static/page/1?smoke_id={smoke_id}&utm_source=smoke#top")
    parser.add_argument("--expect-status-code", type=int, default=200)
    parser.add_argument("--expect-frontier-status", default="delayed", choices=["delayed", "done", "dead"])
    parser.add_argument("--expect-next-link", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--mock-site-addr", default=":18080")
    parser.add_argument("--mock-site-base-url", default="http://localhost:18080")
    parser.add_argument("--wait-seconds", type=float, default=20.0)
    parser.add_argument("--serve-mock-site", action="store_true")
    parser.add_argument("--cleanup-env", action="store_true")
    parser.add_argument("--start-mock-site", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--keep-redis-keys", action="store_true")
    parser.add_argument("--keep-kafka-topics", action="store_true")
    parser.add_argument("--print-summary", action=argparse.BooleanOptionalAction, default=True)
    return parser


def serve_mock_site(addr: str) -> None:
    """只启动 mock-site 并阻塞，方便手动 curl 验证对抗行为。"""
    process = MockSiteProcess(addr)
    process.start()
    print(f"mock-site listening on {addr}")
    print("press Ctrl+C to stop")
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        process.stop()


def cleanup_env(redis_url: str, kafka_bootstrap: str, mock_site_addr: str) -> None:
    """清理 smoke 临时 Redis key、Kafka topic，并停止本地 mock-site。"""
    store = RedisFrontierStore(redis_url=redis_url, namespace="webone:smoke")
    redis_keys = list(store._redis.scan_iter("webone:smoke:*"))  # noqa: SLF001 - local cleanup tool.
    if redis_keys:
        store._redis.delete(*redis_keys)  # noqa: SLF001 - local cleanup tool.

    admin = AdminClient({"bootstrap.servers": kafka_bootstrap})
    topics = [
        topic
        for topic in admin.list_topics(timeout=5).topics
        if topic.startswith("fetch_tasks_smoke_") or topic.startswith("crawl_results_smoke_")
    ]
    if topics:
        delete_topics(kafka_bootstrap, topics)
    stopped = stop_mock_site_by_addr(mock_site_addr)
    print(f"cleanup redis_keys={len(redis_keys)} kafka_topics={len(topics)} mock_site_processes={stopped}")


class MockSiteProcess:
    def __init__(self, addr: str) -> None:
        self._addr = addr
        self._process: subprocess.Popen[str] | None = None

    def start(self) -> None:
        env = os.environ.copy()
        env["MOCK_SITE_ADDR"] = self._addr
        # 使用子进程启动 mock-site，让 smoke 一条命令即可跑通；
        # stdout/stderr 合并保留在管道里，失败时不会污染正常 summary 输出。
        self._process = subprocess.Popen(
            ["go", "run", "./cmd/mock-site"],
            cwd=ROOT / "mock-site",
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

    def stop(self) -> None:
        if self._process is None:
            return
        self._process.terminate()
        try:
            self._process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._process.kill()
            self._process.wait(timeout=5)


def wait_for_http(url: str, timeout_seconds: float) -> None:
    """等待 mock-site 健康检查可访问。"""
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=1) as response:
                if 200 <= response.status < 300:
                    return
        except Exception as exc:  # noqa: BLE001 - smoke tool reports the last connection error.
            last_error = exc
        time.sleep(0.2)
    raise RuntimeError(f"timed out waiting for {url}: {last_error}")


def join_url(base_url: str, path: str) -> str:
    """把 base URL 和 seed path 拼成完整 URL。"""
    if path.startswith("http://") or path.startswith("https://"):
        return path
    return base_url.rstrip("/") + "/" + path.lstrip("/")


def poll_worker_until_processed(
    worker: KafkaFetcherWorker,
    *,
    expected_url_hash: str,
    timeout_seconds: float,
):
    """轮询 fetcher worker，直到处理到本次 smoke 的 fetch task。"""
    deadline = time.monotonic() + timeout_seconds
    last_result = None
    while time.monotonic() < deadline:
        result = worker.process_once(timeout_seconds=0.5)
        last_result = result
        # 如果调用方显式指定共享 topic，里面可能存在历史消息；这里只接受本次 url_hash。
        if result.task is not None and result.task.url_hash == expected_url_hash:
            return result
    raise RuntimeError(f"worker did not process expected task; last_result={last_result}")


def poll_result_until_handled(
    handler: KafkaResultHandler,
    *,
    expected_url_hash: str,
    timeout_seconds: float,
):
    """轮询 result handler，直到处理到本次 smoke 的 crawl result。"""
    deadline = time.monotonic() + timeout_seconds
    last_result = None
    while time.monotonic() < deadline:
        result = handler.poll_once(timeout_seconds=0.5)
        last_result = result
        if result.handling is None or result.handling.task is None:
            continue
        # 如果调用方显式指定共享 topic，需要过滤历史消息。
        if result.handling.task.url_hash == expected_url_hash:
            return result
    raise RuntimeError(f"result handler did not process expected result; last_result={last_result}")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def delete_topics(bootstrap_servers: str, topics: list[str]) -> None:
    """删除本次 smoke 创建的临时 topic；失败不影响主流程结果。"""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    futures = admin.delete_topics(topics, operation_timeout=5)
    for future in futures.values():
        try:
            future.result(timeout=5)
        except Exception:
            pass


def stop_mock_site_by_addr(addr: str) -> int:
    """按监听端口停止本地 mock-site 进程，供 --cleanup-env 使用。"""
    port = addr.rsplit(":", 1)[-1]
    if not port.isdigit():
        return 0
    result = subprocess.run(
        ["lsof", "-tiTCP:" + port, "-sTCP:LISTEN"],
        check=False,
        capture_output=True,
        text=True,
    )
    pids = [int(line) for line in result.stdout.splitlines() if line.strip().isdigit()]
    stopped = 0
    for pid in pids:
        if not is_mock_site_process(pid):
            continue
        try:
            os.kill(pid, 15)
            stopped += 1
        except ProcessLookupError:
            continue
    return stopped


def is_mock_site_process(pid: int) -> bool:
    mock_site_dir = ROOT / "mock-site"
    cwd = subprocess.run(
        ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
        check=False,
        capture_output=True,
        text=True,
    )
    if str(mock_site_dir) in cwd.stdout:
        return True

    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "command="],
        check=False,
        capture_output=True,
        text=True,
    )
    command = result.stdout.strip()
    return str(mock_site_dir) in command or "go run ./cmd/mock-site" in command


if __name__ == "__main__":
    raise SystemExit(main())
