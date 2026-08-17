"""Policy Controller 的核心状态和反馈事件模型。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from urllib.parse import urlsplit
import hashlib


@dataclass(frozen=True)
class SeedPolicy:
    """Policy Controller 持久化的 seed 重访策略。"""

    url_hash: str
    normalized_url: str
    domain: str
    revisit_interval_seconds: float = 86400.0
    next_fetch_at: float = 0.0
    last_fetch_at: float | None = None
    last_feedback_window_end_ms: int = 0
    created_at: float = 0.0
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class DomainPolicy:
    """Policy Controller 持久化的 domain 策略；weight 表示严格调度优先级。"""

    domain: str
    weight: float = 1.0
    qps: float = 10.0
    token_bucket_cap: float = 10.0
    quality_factor: float = 1.0
    qps_multiplier: float = 1.0
    last_quality_feedback_window_end_ms: int = 0
    last_transport_feedback_window_end_ms: int = 0
    created_at: float = 0.0
    updated_at: float = 0.0

    @property
    def base_qps(self) -> float:
        """返回 Spark 内容质量反馈调整后的长期基础 QPS。"""

        return max(self.qps * self.quality_factor, 0.001)

    @property
    def effective_qps(self) -> float:
        """返回写入 Frontier 的有效 QPS。"""

        return max(self.base_qps * self.qps_multiplier, 0.001)

    @property
    def last_feedback_window_end_ms(self) -> int:
        """兼容旧观测字段，返回两路反馈中的较新时间。"""

        return max(
            self.last_quality_feedback_window_end_ms,
            self.last_transport_feedback_window_end_ms,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            **asdict(self),
            "base_qps": self.base_qps,
            "effective_qps": self.effective_qps,
            "last_feedback_window_end_ms": self.last_feedback_window_end_ms,
        }


@dataclass(frozen=True)
class SeedFreshnessFeedback:
    """Cleaner 产出的 seed links 变化反馈。"""

    event_id: str
    url_hash: str
    normalized_url: str
    domain: str
    fetched_at: float
    link_count: int
    new_link_count: int
    removed_link_count: int
    stable_link_count: int
    link_set_hash: str
    window_end_ms: int


@dataclass(frozen=True)
class SeedCandidateFeedback:
    """Cleaner 产出的高出链 seed 候选反馈。"""

    event_id: str
    url_hash: str
    normalized_url: str
    domain: str
    fetched_at: float
    link_count: int
    window_end_ms: int
    source: str = "cleaner"


@dataclass(frozen=True)
class DomainQualityFeedback:
    """Cleaner 或 Flink 产出的 domain 质量反馈。"""

    event_id: str
    domain: str
    window_start_ms: int
    window_end_ms: int
    suggested_qps_multiplier: float | None = None
    quality_factor: float | None = None
    feedback_type: str | None = None
    sampled_review_count: int | None = None
    accepted_count: int | None = None
    rejected_count: int | None = None
    training_yield_rate: float | None = None
    failure_rate: float = 0.0
    clean_rate: float | None = None
    duplicate_rate: float | None = None
    success_rate: float | None = None
    rate_limited_rate: float | None = None
    source: str = "unknown"


def new_seed_policy(
    normalized_url: str,
    *,
    now: float | None = None,
    cleaner_interval_seconds: float = 86400.0,
) -> SeedPolicy:
    """用默认 Cleaner 周期创建 seed policy。"""

    if cleaner_interval_seconds <= 0:
        raise ValueError("cleaner_interval_seconds must be greater than zero")

    normalized_url = normalized_url.strip()
    if not normalized_url:
        raise ValueError("normalized_url must be non-empty")
    domain = _extract_domain(normalized_url)
    if not domain:
        raise ValueError("normalized_url must include a host")

    timestamp = _now() if now is None else now
    return SeedPolicy(
        url_hash=stable_url_hash(normalized_url),
        normalized_url=normalized_url,
        domain=domain,
        revisit_interval_seconds=cleaner_interval_seconds,
        next_fetch_at=timestamp,
        created_at=timestamp,
        updated_at=timestamp,
    )


def stable_url_hash(normalized_url: str) -> str:
    """生成和 Frontier 一致的 URL hash 输入约定：对 normalized URL 做 SHA-256。"""

    return hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()


def with_updated_seed(seed: SeedPolicy, **changes: object) -> SeedPolicy:
    """返回带更新时间的新 seed policy。"""

    changes.setdefault("updated_at", _now())
    return replace(seed, **changes)


def with_updated_domain(policy: DomainPolicy, **changes: object) -> DomainPolicy:
    """返回带更新时间的新 domain policy。"""

    changes.setdefault("updated_at", _now())
    return replace(policy, **changes)


def _extract_domain(normalized_url: str) -> str:
    return (urlsplit(normalized_url).hostname or "").lower()


def _now() -> float:
    return datetime.now(timezone.utc).timestamp()
