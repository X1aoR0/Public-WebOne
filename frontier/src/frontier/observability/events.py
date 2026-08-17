"""Frontier 领域观测事件封装。"""

from __future__ import annotations

from typing import Any

from frontier.observability.structured_log import emit_event


def normalize_url_completed(result: Any) -> None:
    emit_event(
        "normalize_url",
        level="WARN" if result.rejected else "INFO",
        message="url normalized" if not result.rejected else "url rejected by normalization",
        url_hash=result.url_hash,
        error_type=result.reject_reason,
        attrs={
            "original_url": result.original_url,
            "normalized_url": result.normalized_url,
            "rejected": result.rejected,
            "removed_query_params": result.removed_query_params,
        },
    )


def submit_url_completed(result: Any, redis_namespace: str) -> None:
    task = result.task
    emit_event(
        "submit_url",
        level="INFO" if task is not None else "WARN",
        message="url submitted to frontier" if task is not None else "url not enqueued",
        url_hash=result.normalize_result.url_hash,
        domain=task.domain if task is not None else None,
        error_type=result.normalize_result.reject_reason,
        attrs={
            "status": result.status.value,
            "original_url": result.normalize_result.original_url,
            "normalized_url": result.normalize_result.normalized_url,
            "redis_namespace": redis_namespace,
        },
    )


def dispatch_no_task(topic: str, dispatcher_id: str) -> None:
    emit_event(
        "dispatch_no_task",
        message="no ready task to dispatch",
        attrs={"topic": topic, "dispatcher_id": dispatcher_id},
    )


def dispatch_failed(dispatched: Any, topic: str, dispatcher_id: str, error: str) -> None:
    emit_event(
        "dispatch_failed",
        level="ERROR",
        message="failed to dispatch fetch task",
        trace_id=dispatched.task_id,
        url_hash=dispatched.task.url_hash,
        domain=dispatched.task.domain,
        error_type="kafka_publish_failed",
        task_id=dispatched.task_id,
        attrs={"topic": topic, "dispatcher_id": dispatcher_id, "error": error},
    )


def dispatch_task(dispatched: Any, metadata: Any, dispatcher_id: str) -> None:
    emit_event(
        "dispatch_task",
        message="fetch task dispatched",
        trace_id=dispatched.task_id,
        url_hash=dispatched.task.url_hash,
        domain=dispatched.task.domain,
        task_id=dispatched.task_id,
        kafka_topic=metadata.topic(),
        kafka_partition=metadata.partition(),
        kafka_offset=metadata.offset(),
        attrs={
            "dispatcher_id": dispatcher_id,
            "normalized_url": dispatched.task.normalized_url,
        },
    )


def dispatch_once_completed(result: Any, dispatcher_id: str) -> None:
    dispatched = result.dispatched_task
    emit_event(
        "dispatch_once_completed",
        level="INFO" if result.status == "dispatched" else "WARN",
        message="dispatch-once command completed",
        trace_id=dispatched.task_id if dispatched is not None else None,
        url_hash=dispatched.task.url_hash if dispatched is not None else None,
        domain=dispatched.task.domain if dispatched is not None else None,
        error_type="kafka_publish_failed" if result.status == "produce_failed" else None,
        task_id=dispatched.task_id if dispatched is not None else None,
        kafka_topic=result.topic,
        kafka_partition=result.partition,
        kafka_offset=result.offset,
        attrs={
            "status": result.status.value,
            "dispatcher_id": dispatcher_id,
            "error": result.error,
        },
    )


def crawl_result_invalid(topic: str, error: str) -> None:
    emit_event(
        "crawl_result_invalid",
        level="WARN",
        message="invalid crawl result message",
        error_type="invalid_message",
        attrs={"topic": topic, "error": error},
    )


def crawl_result_handled(topic: str, result: Any, handling: Any) -> None:
    task = handling.task
    succeeded = handling.status.value == "done"
    emit_event(
        "crawl_result_handled",
        level="INFO" if succeeded else "WARN",
        message="crawl result handled",
        trace_id=result.task_id,
        url_hash=result.url_hash,
        domain=task.domain if task is not None else None,
        error_type=result.error_type,
        task_id=result.task_id,
        status_code=result.status_code,
        body_object_key=result.body_path,
        body_sha256=result.body_sha256,
        body_size=result.body_bytes,
        attrs={
            "topic": topic,
            "result_status": handling.status.value,
            "submitted_links_count": len(handling.submitted_links),
            "elapsed_ms": result.elapsed_ms,
            "metadata_path": result.metadata_path,
        },
    )


def crawl_result_no_message(topic: str, timeout_seconds: float) -> None:
    emit_event(
        "crawl_result_no_message",
        message="no crawl result message polled",
        attrs={"topic": topic, "timeout_seconds": timeout_seconds},
    )


def crawl_result_consume_failed(topic: str, error: str) -> None:
    emit_event(
        "crawl_result_consume_failed",
        level="ERROR",
        message="failed to consume crawl result",
        error_type="kafka_consume_failed",
        attrs={"topic": topic, "error": error},
    )


def crawl_result_commit_failed(topic: str, error: str) -> None:
    emit_event(
        "crawl_result_commit_failed",
        level="ERROR",
        message="failed to commit crawl result",
        error_type="kafka_consume_failed",
        attrs={"topic": topic, "error": error},
    )


def consume_result_once_completed(result: Any) -> None:
    handling = result.handling
    task = handling.task if handling is not None else None
    emit_event(
        "consume_result_once_completed",
        level="INFO" if result.status == "handled" else "WARN",
        message="consume-result-once command completed",
        trace_id=task.task_id if task is not None else None,
        url_hash=task.url_hash if task is not None else None,
        domain=task.domain if task is not None else None,
        error_type=task.last_error if task is not None else None,
        task_id=task.task_id if task is not None else None,
        attrs={
            "status": result.status.value,
            "handling_status": handling.status.value if handling is not None else None,
            "submitted_links_count": len(handling.submitted_links) if handling is not None else 0,
            "error": result.error,
        },
    )


def consume_result_loop_iteration(result: Any, iteration: int) -> None:
    handling = result.handling
    task = handling.task if handling is not None else None
    emit_event(
        "consume_result_loop_iteration",
        level="ERROR" if result.status == "consume_failed" else "INFO",
        message="consume-result loop iteration completed",
        trace_id=task.task_id if task is not None else None,
        url_hash=task.url_hash if task is not None else None,
        domain=task.domain if task is not None else None,
        error_type=task.last_error if task is not None else None,
        task_id=task.task_id if task is not None else None,
        attrs={
            "iteration": iteration,
            "status": result.status.value,
            "handling_status": handling.status.value if handling is not None else None,
            "submitted_links_count": len(handling.submitted_links) if handling is not None else 0,
            "error": result.error,
        },
    )


def promote_due_loop_iteration(result: Any, iteration: int) -> None:
    emit_event(
        "promote_due_loop_iteration",
        message="promote-due loop iteration completed",
        attrs={
            "iteration": iteration,
            "promoted_count": len(result.promoted_tasks),
            "promoted_tasks": [task.to_dict() for task in result.promoted_tasks],
        },
    )


def wake_domain_loop_iteration(result: Any, iteration: int) -> None:
    emit_event(
        "wake_domain_loop_iteration",
        message="wake-domain loop iteration completed",
        attrs={
            "iteration": iteration,
            "woken_count": len(result.woken_domains),
            "woken_domains": result.woken_domains,
        },
    )


def reclaim_loop_iteration(result: Any, iteration: int) -> None:
    emit_event(
        "reclaim_loop_iteration",
        message="reclaim loop iteration completed",
        attrs={
            "iteration": iteration,
            "reclaimed_count": len(result.reclaimed_tasks),
            "dead_count": len(result.dead_tasks),
            "reclaimed_tasks": [task.to_dict() for task in result.reclaimed_tasks],
            "dead_tasks": [task.to_dict() for task in result.dead_tasks],
        },
    )


def frontier_worker_loop_failed(name: str, exit_code: int | None, exc: BaseException | None) -> None:
    emit_event(
        "frontier_worker_loop_failed",
        level="ERROR",
        message="frontier worker loop failed",
        error_type=type(exc).__name__ if exc is not None else "loop_exit",
        attrs={
            "loop": name,
            "exit_code": exit_code,
            "error": str(exc) if exc is not None else None,
        },
    )


def dispatch_loop_iteration(result: Any, dispatcher_id: str, iteration: int) -> None:
    dispatched = result.dispatched_task
    emit_event(
        "dispatch_loop_iteration",
        level="ERROR" if result.status == "produce_failed" else "INFO",
        message="dispatch loop iteration completed",
        trace_id=dispatched.task_id if dispatched is not None else None,
        url_hash=dispatched.task.url_hash if dispatched is not None else None,
        domain=dispatched.task.domain if dispatched is not None else None,
        error_type="kafka_publish_failed" if result.status == "produce_failed" else None,
        task_id=dispatched.task_id if dispatched is not None else None,
        kafka_topic=result.topic,
        kafka_partition=result.partition,
        kafka_offset=result.offset,
        attrs={
            "iteration": iteration,
            "status": result.status.value,
            "dispatcher_id": dispatcher_id,
            "error": result.error,
        },
    )
