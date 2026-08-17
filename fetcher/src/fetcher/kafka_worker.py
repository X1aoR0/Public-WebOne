"""Kafka worker that bridges Frontier fetch_tasks and Fetcher backends."""

from __future__ import annotations

import asyncio
import json
from dataclasses import asdict, dataclass
from enum import StrEnum
from threading import Lock
from typing import Any

from confluent_kafka import Consumer, Producer

from fetcher.backend import FetchBackend
from fetcher.backends.playwright import PlaywrightBackend
from fetcher.crawl.context import CrawlContext
from fetcher.crawl.router import CrawlPluginRouter
from fetcher.models import CrawlRequest, FetchErrorType
from fetcher import observability as events
from fetcher.request.profiles import RequestProfileRegistry
from fetcher.storage import RawStorage
from frontier.models import CrawlResult as FrontierCrawlResult


class WorkerProcessStatus(StrEnum):
    """Fetcher worker 单次处理结果。"""
    # 成功消费 fetch_tasks，抓取，落盘，发送 crawl_results，并提交 offset
    PROCESSED = "processed"
    # poll 超时，没拿到任务
    NO_MESSAGE = "no_message"
    # fetch_tasks 消息格式不合法
    INVALID_MESSAGE = "invalid_message"
    # Kafka consumer 错误，或者 commit offset 失败
    CONSUME_FAILED = "consume_failed"
    # 抓取完成了，但发送 crawl_results 失败
    PRODUCE_FAILED = "produce_failed"
    # backend.fetch 或 RawStorage 过程异常；worker 会尽量发送 worker_exception 结果
    FETCH_FAILED = "fetch_failed"


# 新增Batch状态
class WorkerBatchStatus(StrEnum):
    """Fetcher worker 单批处理结果。"""

    PROCESSED = "processed"
    NO_MESSAGE = "no_message"
    PARTIAL_FAILED = "partial_failed"
    FAILED = "failed"


@dataclass(frozen=True)
class FetchTask:
    """从 Kafka fetch_tasks 消费到的最小抓取任务。"""

    # 三个必须的字段
    url_hash: str
    task_id: str
    url: str

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class WorkerProcessResult:
    """Worker 单次 poll/fetch/produce 的结构化结果。"""

    status: WorkerProcessStatus
    task: FetchTask | None = None
    crawl_result: FrontierCrawlResult | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        payload = asdict(self)
        if self.crawl_result is not None:
            payload["crawl_result"] = self.crawl_result.to_dict()
        return payload


@dataclass(frozen=True)
class WorkerBatchResult:
    """Worker 单批 poll/commit/fetch/produce 的结构化结果。"""

    status: WorkerBatchStatus
    # 本次想取多少(batch_size)
    requested_count: int
    # 实际认领(commit)了多少
    claimed_count: int
    # 成功抓取并发布的数量
    processed_count: int
    # 失败数量
    failed_count: int
    # Batch里面的result都是一个个WorkerProcessResult
    results: list[WorkerProcessResult]

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        payload = asdict(self)
        payload["results"] = [result.to_dict() for result in self.results]
        return payload


class KafkaFetcherWorker:
    """消费 fetch_tasks，执行 fetcher backend，并发布 crawl_results。"""

    def __init__(
        self,
        # 需要传FetchBackend和RawStorage
        # backend 负责抓URL，Storage负责存储
        backend: FetchBackend,
        raw_storage: RawStorage,
        bootstrap_servers: str = "localhost:9092",
        fetch_tasks_topic: str = "fetch_tasks",
        crawl_results_topic: str = "crawl_results",
        group_id: str = "webone-fetcher-worker",
        client_id: str = "webone-fetcher-worker",
        fetch_timeout_seconds: float = 10.0,
        playwright_concurrency: int = 2,
        request_profile_registry: RequestProfileRegistry | None = None,
        crawl_plugin_router: CrawlPluginRouter | None = None,
        playwright_backend: FetchBackend | None = None,
        consumer: Consumer | None = None,
        producer: Producer | None = None,
    ) -> None:
        self._backend = backend
        if playwright_concurrency < 1:
            raise ValueError("playwright_concurrency must be greater than zero")
        self._playwright_backend = playwright_backend or PlaywrightBackend(
            browser_concurrency=playwright_concurrency,
        )
        self._raw_storage = raw_storage
        self._fetch_tasks_topic = fetch_tasks_topic
        self._crawl_results_topic = crawl_results_topic
        if fetch_timeout_seconds <= 0:
            raise ValueError("fetch_timeout_seconds must be greater than zero")
        self._fetch_timeout_seconds = fetch_timeout_seconds
        self._request_profile_registry = request_profile_registry or RequestProfileRegistry()
        self._crawl_plugin_router = crawl_plugin_router or CrawlPluginRouter()
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                # group.id就是标识所属的ConsumerGroup
                "group.id": group_id,
                # 手动提交offset
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                # 标识当前Consumer的
                "client.id": client_id,
            }
        )
        self._producer = producer or Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
            }
        )
        self._producer_lock = Lock()
        self._subscribed = False

     # process_once 就是_claim_task 和_process_claimed_task两段的拼接
    def process_once(self, timeout_seconds: float = 1.0) -> WorkerProcessResult:
        """消费并处理一条 fetch_tasks 消息。"""
        task, result = self._claim_task(timeout_seconds)
        if result is not None:
            return result
        assert task is not None
        return self._process_claimed_task(task)

    # 
    def process_batch(
        self,
        batch_size: int,
        concurrency: int,
        timeout_seconds: float = 1.0,
    ) -> WorkerBatchResult:
        """先接收并 commit 一批 fetch_tasks，再在进程内并发抓取。"""
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero")
        if concurrency < 1:
            raise ValueError("concurrency must be greater than zero")

        tasks: list[FetchTask] = []
        results: list[WorkerProcessResult] = []
        # claim阶段是串行的
        for _ in range(batch_size):
            task, result = self._claim_task(timeout_seconds)
            if result is not None:
                if result.status is WorkerProcessStatus.NO_MESSAGE:
                    if not tasks and not results:
                        results.append(result)
                    break
                results.append(result)
                break
            assert task is not None
            tasks.append(task)

        if tasks:
            results.extend(asyncio.run(self._process_claimed_tasks(tasks, concurrency)))

        processed_count = sum(1 for result in results if result.status is WorkerProcessStatus.PROCESSED)
        failed_count = sum(
            1
            for result in results
            if result.status not in {WorkerProcessStatus.PROCESSED, WorkerProcessStatus.NO_MESSAGE}
        )
        return WorkerBatchResult(
            status=_batch_status(results),
            requested_count=batch_size,
            claimed_count=len(tasks),
            processed_count=processed_count,
            failed_count=failed_count,
            results=results,
        )

    # 新流程，claim一个task之后立即commit
    def _claim_task(self, timeout_seconds: float) -> tuple[FetchTask | None, WorkerProcessResult | None]:
        """从 Kafka 接收一条任务并立即 commit，成功时返回 FetchTask。"""
        if not self._subscribed:
            # 订阅Topic
            self._consumer.subscribe([self._fetch_tasks_topic])
            self._subscribed = True
        # poll一条消息
        message = self._consumer.poll(timeout_seconds)
        if message is None:
            events.worker_no_message(self._fetch_tasks_topic, timeout_seconds)
            return None, WorkerProcessResult(status=WorkerProcessStatus.NO_MESSAGE)
        if message.error():
            error = str(message.error())
            events.fetch_task_consume_failed(self._fetch_tasks_topic, error)
            return None, WorkerProcessResult(status=WorkerProcessStatus.CONSUME_FAILED, error=error)

        try:
            # 把task解出来
            task = decode_fetch_task(message.value())
        except (TypeError, ValueError, KeyError) as exc:
            events.fetch_task_invalid(self._fetch_tasks_topic, str(exc))
            return None, WorkerProcessResult(status=WorkerProcessStatus.INVALID_MESSAGE, error=str(exc))

        events.fetch_task_received(task, self._fetch_tasks_topic)
        # 这里的 commit 语义是“Fetcher 已接收任务”，不再表示“抓取已完成”。
        # 任务最终完成/丢失由 Frontier 的在途任务超时回收机制兜底。
        commit_error = self._commit(message)
        if commit_error is not None:
            events.fetch_task_commit_failed(task, self._fetch_tasks_topic, commit_error)
            return None, WorkerProcessResult(
                status=WorkerProcessStatus.CONSUME_FAILED,
                task=task,
                error=commit_error,
            )

        return task, None

    # 负责抓取+落盘+发结果
    def _process_claimed_task(self, task: FetchTask) -> WorkerProcessResult:
        """处理已经被 Fetcher 接收并提交 offset 的任务。"""
        try:
            # 走后端完成爬取
            crawl_result = asyncio.run(self._fetch(task))
        except Exception as exc:  # pragma: no cover - concrete backend dependent
            crawl_result = FrontierCrawlResult(
                url_hash=task.url_hash,
                task_id=task.task_id,
                error_type="worker_exception",
            )
            produced_error = self._produce_result(crawl_result)
            if produced_error is not None:
                events.crawl_result_publish_failed(task, self._crawl_results_topic, produced_error, crawl_result)
                return WorkerProcessResult(
                    status=WorkerProcessStatus.PRODUCE_FAILED,
                    task=task,
                    crawl_result=crawl_result,
                    error=produced_error,
                )
            return WorkerProcessResult(
                status=WorkerProcessStatus.FETCH_FAILED,
                task=task,
                crawl_result=crawl_result,
                error=str(exc),
            )
        # 处理结果，主要是生产消息
        produced_error = self._produce_result(crawl_result)
        if produced_error is not None:
            events.crawl_result_publish_failed(task, self._crawl_results_topic, produced_error, crawl_result)
            return WorkerProcessResult(
                status=WorkerProcessStatus.PRODUCE_FAILED,
                task=task,
                crawl_result=crawl_result,
                error=produced_error,
            )
        events.fetch_task_processed(task, crawl_result, self._crawl_results_topic)
        return WorkerProcessResult(status=WorkerProcessStatus.PROCESSED, task=task, crawl_result=crawl_result)
    
    # 注意这里是tasks
    async def _process_claimed_tasks(self, tasks: list[FetchTask], concurrency: int) -> list[WorkerProcessResult]:
        # 用asyncio.Semaphore限制同时在飞的抓取数
        semaphore = asyncio.Semaphore(concurrency)

        async def run_one(task: FetchTask) -> WorkerProcessResult:
            async with semaphore:
                return await self._process_claimed_task_async(task)

        # 让整批并发抓取复用 HTTP backend、Playwright backend 和插件自持资源。
        await self._open_backend()
        try:
            await self._open_playwright_backend()
        except Exception:
            await self._close_backend()
            raise
        try:
            await self._open_crawl_plugins()
        except Exception:
            await self._close_playwright_backend()
            await self._close_backend()
            raise
        try:
            # 这里全是await，
            return list(await asyncio.gather(*(run_one(task) for task in tasks)))
        finally:
            await self._close_crawl_plugins()
            await self._close_playwright_backend()
            await self._close_backend()

    async def _open_backend(self) -> None:
        """batch 开始前初始化 backend 可复用资源；backend 未实现则跳过。"""
        opener = getattr(self._backend, "open", None)
        if opener is not None:
            await opener()

    async def _close_backend(self) -> None:
        """batch 结束后释放 backend 可复用资源；backend 未实现则跳过。"""
        closer = getattr(self._backend, "close", None)
        if closer is not None:
            await closer()

    async def _open_playwright_backend(self) -> None:
        """batch 开始前启动 Playwright backend。"""
        opener = getattr(self._playwright_backend, "open", None)
        if opener is not None:
            await opener()

    async def _close_playwright_backend(self) -> None:
        """batch 结束后关闭 Playwright backend。"""
        closer = getattr(self._playwright_backend, "close", None)
        if closer is not None:
            await closer()

    async def _open_crawl_plugins(self) -> None:
        """batch 开始前初始化插件自持资源，如 Playwright browser。"""
        await self._crawl_plugin_router.open()

    async def _close_crawl_plugins(self) -> None:
        """batch 结束后释放插件自持资源。"""
        await self._crawl_plugin_router.close()

    async def _process_claimed_task_async(self, task: FetchTask) -> WorkerProcessResult:
        try:
            crawl_result = await self._fetch(task)
        except Exception as exc:  # pragma: no cover - concrete backend dependent
            crawl_result = FrontierCrawlResult(
                url_hash=task.url_hash,
                task_id=task.task_id,
                error_type="worker_exception",
            )
            produced_error = await asyncio.to_thread(self._produce_result, crawl_result)
            if produced_error is not None:
                events.crawl_result_publish_failed(task, self._crawl_results_topic, produced_error, crawl_result)
                return WorkerProcessResult(
                    status=WorkerProcessStatus.PRODUCE_FAILED,
                    task=task,
                    crawl_result=crawl_result,
                    error=produced_error,
                )
            return WorkerProcessResult(
                status=WorkerProcessStatus.FETCH_FAILED,
                task=task,
                crawl_result=crawl_result,
                error=str(exc),
            )

        produced_error = await asyncio.to_thread(self._produce_result, crawl_result)
        if produced_error is not None:
            events.crawl_result_publish_failed(task, self._crawl_results_topic, produced_error, crawl_result)
            return WorkerProcessResult(
                status=WorkerProcessStatus.PRODUCE_FAILED,
                task=task,
                crawl_result=crawl_result,
                error=produced_error,
            )
        events.fetch_task_processed(task, crawl_result, self._crawl_results_topic)
        return WorkerProcessResult(status=WorkerProcessStatus.PROCESSED, task=task, crawl_result=crawl_result)

    def close(self) -> None:
        """关闭 Kafka consumer。"""
        self._consumer.close()

    async def _fetch(self, task: FetchTask) -> FrontierCrawlResult:
        events.fetch_started(task, self._backend.name)
        context = CrawlContext(
            backend=self._backend,
            backends={
                self._backend.name: self._backend,
                "playwright": self._playwright_backend,
            },
            request_profile_registry=self._request_profile_registry,
        )
        plugin_result = await self._crawl_plugin_router.fetch(
            context,
            CrawlRequest(
                url=task.url,
                timeout_seconds=self._fetch_timeout_seconds,
            ),
        )
        result = plugin_result.crawl_result
        stored = await asyncio.to_thread(self._raw_storage.write_result, result)
        metadata = stored.metadata
        crawl_result = FrontierCrawlResult(
            url_hash=task.url_hash,
            task_id=task.task_id,
            status_code=metadata.status_code,
            error_type=_error_value(metadata.error_type),
            final_url=str(metadata.final_url),
            body_path=str(stored.body_path) if stored.body_path is not None else metadata.body_path,
            metadata_path=str(stored.metadata_path),
            body_sha256=metadata.body_sha256,
            body_bytes=metadata.body_bytes,
            elapsed_ms=metadata.elapsed_ms,
            links=metadata.links,
            fetched_at=metadata.fetched_at.isoformat(),
        )
        events.fetch_completed(task, self._backend.name, crawl_result, result.success)
        return crawl_result

    def _produce_result(self, result: FrontierCrawlResult) -> str | None:
        delivery: dict[str, Any] = {}

        def on_delivery(error, message) -> None:
            delivery["error"] = error
            delivery["message"] = message

        with self._producer_lock:
            self._producer.produce(
                self._crawl_results_topic,
                key=result.url_hash.encode("utf-8"),
                value=encode_worker_crawl_result(result).encode("utf-8"),
                on_delivery=on_delivery,
            )
            self._producer.flush()
        if delivery.get("error") is not None:
            return str(delivery["error"])
        return None

    def _commit(self, message) -> str | None:
        try:
            self._consumer.commit(message=message, asynchronous=False)
        except Exception as exc:  # noqa: BLE001 - Kafka client/fakes may wrap commit failures differently.
            return str(exc)
        return None


def decode_fetch_task(raw_value: bytes | str) -> FetchTask:
    """把 fetch_tasks topic 中的 JSON 消息解析成 FetchTask。"""
    if isinstance(raw_value, bytes):
        raw_value = raw_value.decode("utf-8")
    payload = json.loads(raw_value)
    if not isinstance(payload, dict):
        raise ValueError("fetch task must be a JSON object")

    return FetchTask(
        url_hash=_required_str(payload, "url_hash"),
        task_id=_required_str(payload, "task_id"),
        url=_required_str(payload, "url"),
    )


def encode_worker_crawl_result(result: FrontierCrawlResult) -> str:
    """Worker 侧把 CrawlResult 编码成 crawl_results 消息。"""
    return json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True)


def _batch_status(results: list[WorkerProcessResult]) -> WorkerBatchStatus:
    if not results or all(result.status is WorkerProcessStatus.NO_MESSAGE for result in results):
        return WorkerBatchStatus.NO_MESSAGE
    failed = [result for result in results if result.status is not WorkerProcessStatus.PROCESSED]
    if not failed:
        return WorkerBatchStatus.PROCESSED
    if any(result.status is WorkerProcessStatus.PROCESSED for result in results):
        return WorkerBatchStatus.PARTIAL_FAILED
    return WorkerBatchStatus.FAILED


def _error_value(error_type: FetchErrorType | str | None) -> str | None:
    if error_type is None:
        return None
    if isinstance(error_type, FetchErrorType):
        return error_type.value
    return str(error_type)


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload[key]
    if not isinstance(value, str) or not value:
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _optional_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


def _optional_float(payload: dict[str, Any], key: str) -> float | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int | float):
        raise ValueError(f"{key} must be a number")
    return float(value)
