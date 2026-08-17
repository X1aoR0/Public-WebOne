"""Frontier state store interface."""

from __future__ import annotations

from typing import Protocol

from frontier.models import DispatchedTask, FrontierTask, ReclaimResult


class FrontierStore(Protocol):
    """Frontier 在线状态存储协议。"""

    def add_seen(self, url_hash: str) -> bool: ...

    def save_task(self, task: FrontierTask) -> None: ...

    def schedule_delayed(self, task: FrontierTask) -> None: ...

    def promote_due(self, now: float, limit: int) -> list[FrontierTask]: ...

    def set_domain_weight(self, domain: str, weight: float) -> None: ...

    def set_domain_rate(self, domain: str, qps: float, token_bucket_cap: float) -> None: ...

    def set_domain_policy(
        self,
        domain: str,
        weight: float,
        qps: float,
        token_bucket_cap: float,
        *,
        configured_qps: float | None = None,
        base_qps: float | None = None,
        quality_factor: float | None = None,
        transport_multiplier: float | None = None,
    ) -> None: ...

    def wake_due_domains(self, now: float, limit: int) -> list[str]: ...

    def enqueue_seed_task(self, task: FrontierTask, now: float) -> FrontierTask | None: ...

    def enqueue_ready(self, url_hash: str) -> None: ...

    def dequeue_ready(self) -> FrontierTask | None: ...

    def prepare_dispatch(
        self,
        dispatcher_id: str,
        task_id: str,
        dispatched_at: float,
    ) -> DispatchedTask | None: ...

    def get_task(self, url_hash: str) -> FrontierTask | None: ...

    def mark_done(
        self,
        url_hash: str,
        last_fetch_at: float | None = None,
        *,
        task_id: str | None = None,
    ) -> FrontierTask | None: ...

    def mark_dead(
        self,
        url_hash: str,
        reason: str | None = None,
        *,
        retry_count: int | None = None,
        task_id: str | None = None,
    ) -> FrontierTask | None: ...

    def task_matches(self, url_hash: str, task_id: str) -> bool: ...

    def release_dispatch(
        self,
        url_hash: str,
        task_id: str,
        reason: str | None = None,
        *,
        retry_count: int | None = None,
    ) -> FrontierTask | None: ...

    def reclaim_expired_dispatched(
        self,
        now: float,
        timeout_seconds: int,
        max_retries: int,
    ) -> ReclaimResult: ...
