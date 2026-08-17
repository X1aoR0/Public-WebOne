"""Frontier 链路使用的数据模型。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from enum import StrEnum
from typing import Any

@dataclass(frozen=True)
class NormalizeResult:
    """单次 URL 规范化的结构化结果。"""

    original_url: str
    normalized_url: str | None
    url_hash: str | None
    rejected: bool
    reject_reason: str | None
    removed_query_params: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)

class URLTaskStatus(StrEnum):
    """URL 任务在 Frontier 内部的生命周期状态。"""

    # 已到抓取时间，可以由 Frontier Dispatcher 派发。
    READY = "ready"
    # 尚未到 next_fetch_at，后续由 delayed queue 提升为 READY。
    DELAYED = "delayed"
    # 已由 Frontier Dispatcher 派发到 Kafka fetch_tasks。
    DISPATCHED = "dispatched"
    # 旧版本的抓取成功终态；后续接入重访循环后由 DELAYED 替代。
    DONE = "done"
    # 不再继续抓取；后续重试队列补上后，超过重试次数也会进入这个状态。
    DEAD = "dead"

class URLSubmitStatus(StrEnum):
    """提交 raw URL 后的调度结果。"""

    # 规范化成功，且 URL hash 首次出现，已经进入 READY queue。
    READY = "ready"
    # 规范化成功，但 next_fetch_at 尚未到达，已保存为 DELAYED。
    DELAYED = "delayed"
    # 规范化成功，但 URL hash 已经见过，不重复入队。
    DUPLICATE = "duplicate"
    # URL 本身不可调度，例如空 URL、缺 host 或非 HTTP/HTTPS scheme。
    REJECTED = "rejected"


class ResultStatus(StrEnum):
    """Fetcher 结果被 Frontier 消费后的处理状态。"""

    # 结果有效，任务已经标记成功。
    DONE = "done"
    # 结果是瞬时失败，任务已重新进入 READY queue。
    RETRY = "retry"
    # 结果有效，任务已经标记最终失败。
    DEAD = "dead"
    # 结果对应的任务不存在，通常是过期事件或错误上报。
    UNKNOWN_TASK = "unknown_task"
    # 结果的 task_id 和当前派发实例不匹配，说明这是旧派发结果。
    STALE_RESULT = "stale_result"


@dataclass(frozen=True)
class FrontierTask:
    """进入 Frontier 调度队列的规范化 URL 任务。"""

    # 页面中发现的原始 URL，用于追踪来源和排查问题。
    original_url: str
    # 经过 normalization 后的稳定 URL，fetcher 实际按它抓取。
    normalized_url: str
    # normalized_url 的稳定 hash，是 dedup、队列和元信息索引的主键。
    url_hash: str
    # URL 所属 domain，后续做 domain quota 和质量反馈时会用到。
    domain: str

    # URL 最早允许抓取的 Unix 时间戳（秒）；由 Policy Controller 写入 seed 时决定。
    next_fetch_at: float = 0.0
    # 最近一次成功抓取的 Unix 时间戳（秒）；首次抓取前为空。
    last_fetch_at: float | None = None
    # 重试次数预留字段；当前还没有 retry queue。
    retry_count: int = 0
    status: URLTaskStatus = URLTaskStatus.READY
    # 最近一次失败原因，用于 dead/retry 状态排查。
    last_error: str | None = None

    # 当前派发任务的 dispatcher；ready/delayed/done/dead 状态通常为空。
    dispatcher_id: str | None = None
    # 当前派发实例的唯一标识；Fetcher 回写时带回它，避免旧结果覆盖新状态。
    task_id: str | None = None
    # 派发到 Kafka fetch_tasks 的时间戳；后续可用于 dispatching 超时回收。
    dispatched_at: float | None = None

    def transition_to_ready(
        self,
        *,
        retry_count: int | None = None,
    ) -> "FrontierTask":
        """清除派发信息并进入 READY。"""
        if self.status not in {
            URLTaskStatus.READY,
            URLTaskStatus.DELAYED,
            URLTaskStatus.DISPATCHED,
        }:
            raise ValueError(f"cannot transition {self.status.value} task to ready")
        return replace(
            self,
            retry_count=self.retry_count if retry_count is None else retry_count,
            status=URLTaskStatus.READY,
            last_error=None,
            dispatcher_id=None,
            task_id=None,
            dispatched_at=None,
        )

    def transition_to_dispatched(
        self,
        dispatcher_id: str,
        task_id: str,
        dispatched_at: float,
    ) -> "FrontierTask":
        """记录本次派发信息并从 READY 进入 DISPATCHED。"""
        if self.status is not URLTaskStatus.READY:
            raise ValueError(f"cannot dispatch task from {self.status.value}")
        return replace(
            self,
            status=URLTaskStatus.DISPATCHED,
            last_error=None,
            dispatcher_id=dispatcher_id,
            task_id=task_id,
            dispatched_at=dispatched_at,
        )

    def transition_to_delayed(
        self,
        next_fetch_at: float,
        *,
        last_fetch_at: float | None = None,
        last_error: str | None = None,
    ) -> "FrontierTask":
        """清除派发信息并等待 delayed queue 在 next_fetch_at 到期后提升。"""
        if self.status not in {URLTaskStatus.READY, URLTaskStatus.DISPATCHED}:
            raise ValueError(f"cannot transition {self.status.value} task to delayed")
        return replace(
            self,
            status=URLTaskStatus.DELAYED,
            next_fetch_at=next_fetch_at,
            last_fetch_at=self.last_fetch_at if last_fetch_at is None else last_fetch_at,
            last_error=last_error,
            dispatcher_id=None,
            task_id=None,
            dispatched_at=None,
        )

    def transition_to_done(self, *, last_fetch_at: float | None = None) -> "FrontierTask":
        """清除派发信息并结束不再重访的成功任务。"""
        if self.status is not URLTaskStatus.DISPATCHED:
            raise ValueError(f"cannot complete task from {self.status.value}")
        return replace(
            self,
            status=URLTaskStatus.DONE,
            last_fetch_at=self.last_fetch_at if last_fetch_at is None else last_fetch_at,
            last_error=None,
            dispatcher_id=None,
            task_id=None,
            dispatched_at=None,
        )

    def transition_to_dead(
        self,
        reason: str | None = None,
        *,
        retry_count: int | None = None,
    ) -> "FrontierTask":
        """清除派发信息并进入不再调度的 DEAD。"""
        if self.status not in {
            URLTaskStatus.READY,
            URLTaskStatus.DELAYED,
            URLTaskStatus.DISPATCHED,
        }:
            raise ValueError(f"cannot fail task from {self.status.value}")
        return replace(
            self,
            retry_count=self.retry_count if retry_count is None else retry_count,
            status=URLTaskStatus.DEAD,
            last_error=reason,
            dispatcher_id=None,
            task_id=None,
            dispatched_at=None,
        )

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class URLSubmitResult:
    """一次 raw URL 提交到 Frontier 后的结构化结果。"""

    status: URLSubmitStatus
    # 即使 rejected/duplicate，也保留 normalize 结果，方便调用方知道原因。
    normalize_result: NormalizeResult
    # 只有真正入队时才会返回 task；duplicate/rejected 不创建新任务。
    task: FrontierTask | None = None

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class DispatchedTask:
    """Frontier Dispatcher 准备发布到 Kafka fetch_tasks 的任务。"""

    task: FrontierTask
    # 本次派发实例的 ID；Fetcher 回写 crawl_results 时必须带回它。
    task_id: str
    dispatcher_id: str
    # Dispatcher 准备派发任务的时间。
    dispatched_at: float

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class CrawlResult:
    """Fetcher 抓取完成后反馈给 Frontier 的结果事件。"""

    url_hash: str
    task_id: str
    status_code: int | None = None
    error_type: str | None = None
    final_url: str | None = None
    body_path: str | None = None
    metadata_path: str | None = None
    body_sha256: str | None = None
    body_bytes: int = 0
    elapsed_ms: int = 0
    links: list[str] = field(default_factory=list)
    fetched_at: str | None = None

    @property
    def succeeded(self) -> bool:
        """判断抓取结果是否可视为成功。"""
        return self.error_type is None and self.status_code is not None and 200 <= self.status_code < 400

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class ResultHandling:
    """Frontier 消费 Fetcher 结果后的处理结果。"""

    status: ResultStatus
    task: FrontierTask | None = None
    submitted_links: list[URLSubmitResult] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)

@dataclass(frozen=True)
class ReclaimResult:
    """一次 dispatched 超时回收后的结构化结果。"""
    # 超时后重新放回 READY queue 的任务
    reclaimed_tasks: list[FrontierTask] = field(default_factory=list)
    # 超时且超过最大重试次数，最终置 dead 的任务
    dead_tasks: list[FrontierTask] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class PromotionResult:
    """一次 delayed URL 到期提升的结构化结果。"""

    promoted_tasks: list[FrontierTask] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)


@dataclass(frozen=True)
class DomainWakeResult:
    """一次 domain token 恢复唤醒的结构化结果。"""

    woken_domains: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """转换成可 JSON 序列化的普通 dict。"""
        return asdict(self)
