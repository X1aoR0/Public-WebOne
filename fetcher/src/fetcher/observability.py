"""Fetcher 领域观测事件封装。"""

from __future__ import annotations

from typing import Any

from fetcher.structured_log import emit_event


def worker_no_message(topic: str, timeout_seconds: float) -> None:
    emit_event(
        "worker_no_message",
        message="no fetch task message polled",
        attrs={"topic": topic, "timeout_seconds": timeout_seconds},
    )


def fetch_task_consume_failed(topic: str, error: str) -> None:
    emit_event(
        "fetch_task_consume_failed",
        level="ERROR",
        message="failed to consume fetch task",
        error_type="kafka_consume_failed",
        attrs={"topic": topic, "error": error},
    )


def fetch_task_invalid(topic: str, error: str) -> None:
    emit_event(
        "fetch_task_invalid",
        level="WARN",
        message="invalid fetch task message",
        error_type="invalid_message",
        attrs={"topic": topic, "error": error},
    )


def fetch_task_received(task: Any, topic: str) -> None:
    emit_event(
        "fetch_task_received",
        message="fetch task received",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        task_id=task.task_id,
        attrs={"topic": topic, "url": _task_url(task)},
    )


def crawl_result_publish_failed(task: Any, topic: str, error: str, crawl_result: Any | None = None) -> None:
    emit_event(
        "crawl_result_publish_failed",
        level="ERROR",
        message="failed to publish crawl result",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        error_type="kafka_publish_failed",
        task_id=task.task_id,
        status_code=crawl_result.status_code if crawl_result is not None else None,
        attrs={"topic": topic, "error": error},
    )


def fetch_task_commit_failed(
    task: Any,
    topic: str,
    error: str,
    crawl_result: Any | None = None,
    *,
    after_worker_exception: bool = False,
) -> None:
    emit_event(
        "fetch_task_commit_failed",
        level="ERROR",
        message="failed to commit fetch task after worker exception"
        if after_worker_exception
        else "failed to commit fetch task",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        error_type="kafka_consume_failed",
        task_id=task.task_id,
        status_code=crawl_result.status_code if crawl_result is not None else None,
        attrs={"topic": topic, "error": error},
    )


def fetch_task_processed(task: Any, crawl_result: Any, crawl_results_topic: str) -> None:
    emit_event(
        "fetch_task_processed",
        message="fetch task processed",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        error_type=crawl_result.error_type,
        task_id=task.task_id,
        status_code=crawl_result.status_code,
        body_size=crawl_result.body_bytes,
        body_sha256=crawl_result.body_sha256,
        body_object_key=crawl_result.body_path,
        attrs={
            "crawl_results_topic": crawl_results_topic,
            "elapsed_ms": crawl_result.elapsed_ms,
            "links_count": len(crawl_result.links),
            "metadata_path": crawl_result.metadata_path,
        },
    )


def fetch_started(task: Any, backend_name: str) -> None:
    emit_event(
        "fetch_started",
        message="fetch started",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        task_id=task.task_id,
        attrs={"backend": backend_name, "url": _task_url(task)},
    )


def fetch_completed(task: Any, backend_name: str, crawl_result: Any, success: bool) -> None:
    emit_event(
        "fetch_succeeded" if success else "fetch_failed",
        level="INFO" if success else "WARN",
        message="fetch completed" if success else "fetch failed",
        trace_id=task.task_id,
        url_hash=task.url_hash,
        error_type=crawl_result.error_type,
        task_id=task.task_id,
        status_code=crawl_result.status_code,
        latency_ms=crawl_result.elapsed_ms,
        body_size=crawl_result.body_bytes,
        body_sha256=crawl_result.body_sha256,
        body_object_key=crawl_result.body_path,
        attrs={
            "backend": backend_name,
            "metadata_path": crawl_result.metadata_path,
            "links_count": len(crawl_result.links),
            "final_url": crawl_result.final_url,
        },
    )


def crawl_command_completed(backend_name: str, result: Any, stored: Any) -> None:
    metadata = result.metadata
    emit_event(
        "crawl_command_completed",
        level="INFO" if result.success else "WARN",
        message="crawl command completed",
        trace_id=metadata.url_hash if metadata is not None else None,
        url_hash=metadata.url_hash if metadata is not None else None,
        error_type=str(metadata.error_type) if metadata is not None and metadata.error_type is not None else None,
        status_code=metadata.status_code if metadata is not None else None,
        body_object_key=str(stored.body_path) if stored.body_path is not None else None,
        attrs={
            "backend": backend_name,
            "url": str(result.request.url),
            "metadata_path": str(stored.metadata_path),
            "success": result.success,
        },
    )


def worker_once_completed(result: Any, fetch_tasks_topic: str, crawl_results_topic: str) -> None:
    task = result.task
    crawl_result = result.crawl_result
    emit_event(
        "worker_once_completed",
        level="INFO" if result.status == "processed" else "WARN",
        message="worker-once command completed",
        trace_id=task.task_id if task is not None else None,
        url_hash=task.url_hash if task is not None else None,
        error_type=crawl_result.error_type if crawl_result is not None else None,
        task_id=task.task_id if task is not None else None,
        status_code=crawl_result.status_code if crawl_result is not None else None,
        attrs={
            "status": result.status.value,
            "error": result.error,
            "fetch_tasks_topic": fetch_tasks_topic,
            "crawl_results_topic": crawl_results_topic,
        },
    )


def _task_url(task: Any) -> str | None:
    """兼容 fetch_tasks 新旧字段名，避免日志层绑定协议迁移细节。"""

    return getattr(task, "url", None) or getattr(task, "normalized_url", None)
