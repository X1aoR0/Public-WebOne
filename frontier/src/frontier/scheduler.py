"""Frontier 调度入口，串联 normalization、dedup 和队列状态流转。"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlsplit

from frontier.models import (
    CrawlResult,
    DispatchedTask,
    DomainWakeResult,
    FrontierTask,
    PromotionResult,
    ReclaimResult,
    ResultHandling,
    ResultStatus,
    URLSubmitResult,
    URLSubmitStatus,
    URLTaskStatus,
)
from frontier.url import normalize_url
from frontier.store import FrontierStore


@dataclass(frozen=True)
class HostScopePolicy:
    """按目标 host 给发现 URL 分层的兼容配置。

    历史上这里会给抓取发现的 target/external domain 写 Redis QPS/weight，
    用来限制站外扩散。现在在线 QPS/weight 已收敛到 Policy Controller 的
    domain_policy（含 "*" 默认策略）统一控制，Frontier 不再在发现链接时覆盖
    domain_qps/domain_weights；这些字段保留给 CLI/env 兼容和后续可能的本地优先级使用。
    """
    target_hosts: tuple[str, ...] = ()
    target_domain_weight: float | None = 3.0
    external_domain_weight: float | None = 0.1
    target_qps: float | None = None
    target_token_bucket_cap: float | None = None
    external_qps: float | None = 0.2
    external_token_bucket_cap: float | None = 1.0
    include_subdomains: bool = True

    def __post_init__(self) -> None:
        normalized_hosts = tuple(
            normalized
            for host in self.target_hosts
            if (normalized := _normalize_host(host))
        )
        object.__setattr__(self, "target_hosts", normalized_hosts)
        _validate_rate("target", self.target_qps, self.target_token_bucket_cap)
        _validate_rate("external", self.external_qps, self.external_token_bucket_cap)
        _validate_weight("target", self.target_domain_weight)
        _validate_weight("external", self.external_domain_weight)

    def is_target_host(self, host: str) -> bool:
        """判断 host 是否命中目标 host 或其子 host。"""
        normalized = _normalize_host(host)
        if not normalized:
            return False
        for target in self.target_hosts:
            if normalized == target:
                return True
            if self.include_subdomains and normalized.endswith(f".{target}"):
                return True
        return False

    def priority_for(self, normalized_url: str, base_priority: float) -> float:
        """Host scope 不改写 URL priority；priority 只表达同 domain 内 URL 价值。"""
        return base_priority

    def rate_for(self, normalized_url: str) -> tuple[float | None, float | None]:
        """返回 URL 所属 host 对应的 domain token bucket 配置。"""
        if not self.target_hosts:
            return None, None
        host = _extract_domain(normalized_url)
        if self.is_target_host(host):
            return self.target_qps, self.target_token_bucket_cap
        return self.external_qps, self.external_token_bucket_cap

    def weight_for(self, normalized_url: str) -> float | None:
        """返回 URL 所属 host 对应的 domain 调度权重。"""
        if not self.target_hosts:
            return None
        host = _extract_domain(normalized_url)
        if self.is_target_host(host):
            return self.target_domain_weight
        return self.external_domain_weight

class FrontierScheduler:
    """URL Frontier 的最小调度器。"""

    def __init__(
        self,
        store: FrontierStore,
        host_scope_policy: HostScopePolicy | None = None,
        result_max_retries: int = 3,
    ) -> None:
        if result_max_retries < 0:
            raise ValueError("result_max_retries must not be negative")
        self._store = store
        self._host_scope_policy = host_scope_policy or HostScopePolicy()
        self._result_max_retries = result_max_retries

    def submit(
        self,
        raw_url: str,
        next_fetch_at: float | None = None,
    ) -> URLSubmitResult:
        """提交 raw URL；到期任务进入现有 ready queue，未来任务暂存为 DELAYED。"""
        normalized = normalize_url(raw_url)
        # normalization 已经把非法输入变成结构化 rejected，不让坏 URL 进入存储层。
        if normalized.rejected or normalized.normalized_url is None or normalized.url_hash is None:
            return URLSubmitResult(status=URLSubmitStatus.REJECTED, normalize_result=normalized)

        # add_seen 是去重边界。Redis 版会用 SADD 保证并发下原子去重。
        # add_seen是去重
        is_new = self._store.add_seen(normalized.url_hash)
        if not is_new:
            return URLSubmitResult(status=URLSubmitStatus.DUPLICATE, normalize_result=normalized)

        submitted_at = time.time()
        scheduled_at = submitted_at if next_fetch_at is None else next_fetch_at
        task_status = URLTaskStatus.READY if scheduled_at <= submitted_at else URLTaskStatus.DELAYED

        # 只把规范化后的 URL 放入任务；original_url 作为 trace 信息保留。
        task = FrontierTask(
            original_url=normalized.original_url,
            normalized_url=normalized.normalized_url,
            url_hash=normalized.url_hash,
            domain=_extract_domain(normalized.normalized_url),
            next_fetch_at=scheduled_at,
            status=task_status,
        )
        if task_status is URLTaskStatus.DELAYED:
            self._store.schedule_delayed(task)
            return URLSubmitResult(status=URLSubmitStatus.DELAYED, normalize_result=normalized, task=task)

        # READY 任务进入所属 domain 的 URL 优先队列。
        self._store.save_task(task)
        self._store.enqueue_ready(task.url_hash)
        # enqueue_ready 可能会补充/修正状态字段，这里读取 store 中的最终任务对象。
        enqueued = self._store.get_task(task.url_hash) or task
        return URLSubmitResult(status=URLSubmitStatus.READY, normalize_result=normalized, task=enqueued)

    def next_task(self) -> FrontierTask | None:
        """按 Domain weight 严格优先级取出下一个任务并标记为 DISPATCHED。"""
        return self._store.dequeue_ready()

    def prepare_dispatch(self, dispatcher_id: str) -> DispatchedTask | None:
        """Frontier Dispatcher 准备一条要发布到 Kafka fetch_tasks 的任务。"""
        task_id = uuid.uuid4().hex
        dispatched_at = time.time()
        return self._store.prepare_dispatch(dispatcher_id, task_id, dispatched_at)

    def release_dispatch(self, url_hash: str, task_id: str, reason: str | None = None) -> FrontierTask | None:
        """Kafka 发布失败时释放匹配 task_id 的派发任务回 READY。"""
        return self._store.release_dispatch(url_hash, task_id, reason)

    def complete(self, url_hash: str) -> FrontierTask | None:
        """标记任务抓取成功。"""
        return self._store.mark_done(url_hash)

    def fail(self, url_hash: str, reason: str | None = None) -> FrontierTask | None:
        """标记任务最终失败；重试队列后续阶段再补。"""
        return self._store.mark_dead(url_hash, reason)

    def get_task(self, url_hash: str) -> FrontierTask | None:
        """读取任务当前状态，方便测试和调试。"""
        return self._store.get_task(url_hash)

    def set_domain_weight(self, domain: str, weight: float) -> None:
        """设置 Domain 级调度权重；不改变该 domain 的 URL priority。"""
        self._store.set_domain_weight(domain, weight)

    def set_domain_rate(self, domain: str, qps: float, token_bucket_cap: float) -> None:
        """设置 Domain Token Bucket 的补充速率和桶容量。"""
        self._store.set_domain_rate(domain, qps, token_bucket_cap)

    def wake_due_domains(self, now: float | None = None, limit: int = 100) -> DomainWakeResult:
        """把 token 已恢复的 domain 批量放回 active_domains。"""
        woken = self._store.wake_due_domains(
            now=time.time() if now is None else now,
            limit=limit,
        )
        return DomainWakeResult(woken_domains=woken)

    def promote_due_urls(self, now: float | None = None, limit: int = 100) -> PromotionResult:
        """把 next_fetch_at 已到达的 DELAYED URL 批量提升为 READY。"""
        promoted = self._store.promote_due(
            now=time.time() if now is None else now,
            limit=limit,
        )
        return PromotionResult(promoted_tasks=promoted)

    # 回收超时的dispatched任务
    def reclaim_expired_dispatched(
        self,
        timeout_seconds: int = 300,
        max_retries: int = 3,
        now: float | None = None,
    ) -> ReclaimResult:
        """回收超时未完成的 dispatched 任务，交给 Frontier 重新补发。"""
        return self._store.reclaim_expired_dispatched(
            now=time.time() if now is None else now,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
        )

    def record_result(self, result: CrawlResult) -> ResultHandling:
        """消费 Kafka crawl_results 结果事件，并更新 Frontier 任务状态。"""
        task = self._store.get_task(result.url_hash)
        if task is None:
            return ResultHandling(status=ResultStatus.UNKNOWN_TASK)
        if task.status is not URLTaskStatus.DISPATCHED or task.task_id != result.task_id:
            return ResultHandling(status=ResultStatus.STALE_RESULT, task=task)

        if result.succeeded:
            fetched_at = _parse_fetched_at(result.fetched_at) or time.time()
            updated = self._store.mark_done(
                result.url_hash,
                last_fetch_at=fetched_at,
                task_id=result.task_id,
            )
            if updated is None:
                current = self._store.get_task(result.url_hash)
                return ResultHandling(status=ResultStatus.STALE_RESULT, task=current)
            submitted_links = [self._submit_discovered_link(link) for link in result.links]
            return ResultHandling(
                status=ResultStatus.DONE,
                task=updated,
                submitted_links=submitted_links,
            )

        reason = result.error_type or _status_error(result.status_code)
        retry_count = task.retry_count + 1
        if _is_retryable_result(result) and retry_count <= self._result_max_retries:
            updated = self._store.release_dispatch(
                result.url_hash,
                result.task_id,
                reason,
                retry_count=retry_count,
            )
            if updated is None:
                current = self._store.get_task(result.url_hash)
                return ResultHandling(status=ResultStatus.STALE_RESULT, task=current)
            return ResultHandling(status=ResultStatus.RETRY, task=updated)
        updated = self._store.mark_dead(
            result.url_hash,
            reason,
            retry_count=retry_count if _is_retryable_result(result) else None,
            task_id=result.task_id,
        )
        if updated is None:
            current = self._store.get_task(result.url_hash)
            return ResultHandling(status=ResultStatus.STALE_RESULT, task=current)
        return ResultHandling(status=ResultStatus.DEAD, task=updated)

    def _submit_discovered_link(self, link: str) -> URLSubmitResult:
        """提交抓取发现的 URL。

        Domain QPS / weight 已由 Policy Controller 的 domain_policy 控制。
        Frontier 在这里不再按 target/external 自动写 domain_qps，避免覆盖
        显式 domain policy（例如 zhihu.com 的低速率策略）。没有显式策略的
        新 domain 会自然落到 Redis 中的 "*" 默认 policy。
        """
        normalized = normalize_url(link)
        if normalized.rejected or normalized.normalized_url is None:
            return self.submit(link)
        return self.submit(link)


def _extract_domain(normalized_url: str) -> str:
    """从 normalized URL 中提取小写 domain。"""
    parsed = urlsplit(normalized_url)
    return parsed.hostname or ""


def _normalize_host(host: str) -> str:
    """规范化配置里的 host，允许用户传入裸 host 或 URL。"""
    value = host.strip().lower().rstrip(".")
    if not value:
        return ""
    parsed = urlsplit(value if "://" in value else f"//{value}")
    return (parsed.hostname or value).lower().rstrip(".")


def _is_retryable_result(result: CrawlResult) -> bool:
    if result.status_code is not None:
        return result.status_code == 429 or result.status_code >= 500
    return result.error_type in {
        "worker_exception",
        "timeout",
        "network_error",
        "rate_limited",
        "server_error",
        "unknown",
    }


def _validate_rate(scope_name: str, qps: float | None, token_bucket_cap: float | None) -> None:
    """校验可选 token bucket 配置，要么都不设，要么都为正数。"""
    if qps is None and token_bucket_cap is None:
        return
    if qps is None or token_bucket_cap is None:
        raise ValueError(f"{scope_name} qps and token_bucket_cap must be configured together")
    if qps <= 0:
        raise ValueError(f"{scope_name} qps must be greater than zero")
    if token_bucket_cap < 1:
        raise ValueError(f"{scope_name} token_bucket_cap must be at least one")


def _validate_weight(scope_name: str, weight: float | None) -> None:
    """校验可选 domain 调度权重。"""
    if weight is None:
        return
    if weight <= 0:
        raise ValueError(f"{scope_name} domain weight must be greater than zero")


def _status_error(status_code: int | None) -> str:
    """把非成功 HTTP 状态码转换成稳定错误类型。"""
    if status_code is None:
        return "unknown_error"
    return f"http_{status_code}"


def _parse_fetched_at(value: str | None) -> float | None:
    """把 Fetcher ISO 8601 时间转换成 UTC Unix 秒；缺失或非法时交给调用方兜底。"""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()
