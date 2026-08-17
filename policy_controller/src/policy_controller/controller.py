"""Policy Controller 核心策略逻辑。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from policy_controller.models import (
    DomainPolicy,
    DomainQualityFeedback,
    SeedCandidateFeedback,
    SeedFreshnessFeedback,
    SeedPolicy,
    new_seed_policy,
    stable_url_hash,
    with_updated_domain,
    with_updated_seed,
)
from policy_controller.store import PolicyStore


@dataclass(frozen=True)
class SeedFreshnessApplication:
    """一次 seed freshness feedback 的应用结果。"""

    seed: SeedPolicy
    link_change_rate: float
    interval_seconds: float
    status: str


@dataclass(frozen=True)
class DomainPolicyApplication:
    """一次 domain feedback 的应用结果。"""

    policy: DomainPolicy
    status: str


@dataclass(frozen=True)
class SeedCandidateApplication:
    """一次 seed candidate feedback 的应用结果。"""

    seed: SeedPolicy | None
    status: str


class PolicyController:
    """合并反馈并维护 seed/domain 策略。"""

    def __init__(
        self,
        store: PolicyStore,
        *,
        cleaner_interval_seconds: float = 86400.0,
        min_seed_link_count: int = 20,
        max_revisit_interval_seconds: float = 30 * 86400.0,
    ) -> None:
        if cleaner_interval_seconds <= 0:
            raise ValueError("cleaner_interval_seconds must be greater than zero")
        if min_seed_link_count < 0:
            raise ValueError("min_seed_link_count must not be negative")
        if max_revisit_interval_seconds < cleaner_interval_seconds:
            raise ValueError("max_revisit_interval_seconds must be greater than or equal to cleaner interval")
        self._store = store
        self._cleaner_interval_seconds = cleaner_interval_seconds
        self._min_seed_link_count = min_seed_link_count
        self._max_revisit_interval_seconds = max_revisit_interval_seconds

    def register_seed(
        self,
        normalized_url: str,
        *,
        revisit_interval_seconds: float | None = None,
        now: float | None = None,
    ) -> SeedPolicy:
        """注册一个 seed URL，并让它立即具备首次调度资格。"""

        interval = (
            self._cleaner_interval_seconds
            if revisit_interval_seconds is None
            else revisit_interval_seconds
        )
        if interval <= 0:
            raise ValueError("revisit_interval_seconds must be greater than zero")
        if interval > self._max_revisit_interval_seconds:
            raise ValueError("revisit_interval_seconds must not exceed maximum revisit interval")
        # 规范化seed_policy
        seed = new_seed_policy(
            normalized_url,
            now=now,
            cleaner_interval_seconds=interval,
        )
        self._store.upsert_seed(seed)
        return seed

    def due_seeds(self, *, now: float | None = None, limit: int = 100) -> list[SeedPolicy]:
        """返回到期 seed，供 due loop 写入 Frontier Redis。"""

        return self._store.list_due_seeds(_now() if now is None else now, limit)

    def schedule_synced_seed(self, seed: SeedPolicy, *, synced_at: float) -> bool:
        """写入 Frontier 后推进一个重访周期，避免 due loop 立即重复入队。"""

        return self._store.schedule_seed_revisit(
            seed.url_hash,
            expected_next_fetch_at=seed.next_fetch_at,
            next_fetch_at=synced_at + seed.revisit_interval_seconds,
            updated_at=synced_at,
        )

    def set_default_domain_policy(
        self,
        *,
        weight: float,
        qps: float,
        token_bucket_cap: float,
        now: float | None = None,
    ) -> DomainPolicy:
        """创建或覆盖 domain="*" 的默认策略。"""

        return self.set_domain_policy(
            "*",
            weight=weight,
            qps=qps,
            token_bucket_cap=token_bucket_cap,
            now=now,
        )

    def set_domain_policy(
        self,
        domain: str,
        *,
        weight: float,
        qps: float,
        token_bucket_cap: float,
        now: float | None = None,
    ) -> DomainPolicy:
        """创建或覆盖单个 domain 的调度策略。"""

        normalized_domain = domain.strip().lower().rstrip(".")
        if not normalized_domain:
            raise ValueError("domain must be non-empty")
        if weight <= 0:
            raise ValueError("weight must be greater than zero")
        if qps <= 0:
            raise ValueError("qps must be greater than zero")
        if token_bucket_cap < 1:
            raise ValueError("token_bucket_cap must be at least one")

        timestamp = _now() if now is None else now
        existing = self._store.get_domain_policy(normalized_domain)
        policy = DomainPolicy(
            domain=normalized_domain,
            weight=weight,
            qps=qps,
            token_bucket_cap=token_bucket_cap,
            quality_factor=1.0,
            qps_multiplier=1.0,
            last_quality_feedback_window_end_ms=0,
            last_transport_feedback_window_end_ms=0,
            created_at=existing.created_at if existing is not None else timestamp,
            updated_at=timestamp,
        )
        self._store.upsert_domain_policy(policy)
        return policy

    def apply_seed_freshness(self, feedback: SeedFreshnessFeedback) -> SeedFreshnessApplication:
        """根据 seed links 变化反馈调整下一次重访时间。"""

        existing = self._store.get_seed(feedback.url_hash)
        seed = existing or new_seed_policy(
            feedback.normalized_url,
            now=feedback.fetched_at,
            cleaner_interval_seconds=self._cleaner_interval_seconds,
        )
        if seed.url_hash != feedback.url_hash:
            raise ValueError("feedback url_hash does not match normalized_url")
        if feedback.window_end_ms <= seed.last_feedback_window_end_ms:
            return SeedFreshnessApplication(
                seed=seed,
                link_change_rate=_link_change_rate(feedback),
                interval_seconds=seed.revisit_interval_seconds,
                status="skipped_stale",
            )

        link_change_rate = _link_change_rate(feedback)
        interval = _interval_for_change_rate(
            self._cleaner_interval_seconds,
            self._max_revisit_interval_seconds,
            link_change_rate,
        )
        if feedback.link_count < self._min_seed_link_count:
            interval = self._max_revisit_interval_seconds

        updated = with_updated_seed(
            seed,
            revisit_interval_seconds=interval,
            next_fetch_at=feedback.fetched_at + interval,
            last_fetch_at=feedback.fetched_at,
            last_feedback_window_end_ms=feedback.window_end_ms,
        )
        self._store.upsert_seed(updated)
        return SeedFreshnessApplication(
            seed=updated,
            link_change_rate=link_change_rate,
            interval_seconds=interval,
            status="applied",
        )

    def apply_seed_candidate(self, feedback: SeedCandidateFeedback) -> SeedCandidateApplication:
        """根据 Cleaner 高出链候选反馈注册新 seed。"""

        if feedback.link_count < self._min_seed_link_count:
            return SeedCandidateApplication(seed=None, status="skipped_low_link_count")
        if stable_url_hash(feedback.normalized_url) != feedback.url_hash:
            raise ValueError("feedback url_hash does not match normalized_url")

        existing = self._store.get_seed(feedback.url_hash)
        if existing is not None:
            return SeedCandidateApplication(seed=existing, status="skipped_existing")

        seed = new_seed_policy(
            feedback.normalized_url,
            now=feedback.fetched_at,
            cleaner_interval_seconds=self._cleaner_interval_seconds,
        )
        if seed.domain != feedback.domain:
            raise ValueError("feedback domain does not match normalized_url")
        self._store.upsert_seed(seed)
        return SeedCandidateApplication(seed=seed, status="registered")

    def apply_domain_feedback(self, feedback: DomainQualityFeedback) -> DomainPolicyApplication:
        """根据 Cleaner/Flink domain feedback 更新 domain policy。"""

        existing = self._store.get_domain_policy(feedback.domain)
        policy = existing or self._new_domain_policy(feedback.domain)
        if feedback.source == "cleaner":
            return self._apply_quality_feedback(policy, feedback)
        return self._apply_transport_feedback(policy, feedback)

    def _apply_quality_feedback(
        self,
        policy: DomainPolicy,
        feedback: DomainQualityFeedback,
    ) -> DomainPolicyApplication:
        quality_factor = feedback.quality_factor
        if quality_factor is None:
            quality_factor = feedback.suggested_qps_multiplier
        if quality_factor is None or quality_factor <= 0:
            raise ValueError("quality_factor must be greater than zero")
        quality_factor = min(quality_factor, 1.0)
        if feedback.window_end_ms <= policy.last_quality_feedback_window_end_ms:
            return DomainPolicyApplication(policy=policy, status="skipped_stale")

        updated = with_updated_domain(
            policy,
            quality_factor=quality_factor,
            last_quality_feedback_window_end_ms=feedback.window_end_ms,
        )
        self._store.upsert_domain_policy(updated)
        return DomainPolicyApplication(policy=updated, status="applied")

    def _apply_transport_feedback(
        self,
        policy: DomainPolicy,
        feedback: DomainQualityFeedback,
    ) -> DomainPolicyApplication:
        multiplier = feedback.suggested_qps_multiplier
        if multiplier is None or not 0 < multiplier <= 1:
            raise ValueError("suggested_qps_multiplier must be greater than zero and at most one")
        if feedback.window_end_ms <= policy.last_transport_feedback_window_end_ms:
            return DomainPolicyApplication(policy=policy, status="skipped_stale")

        updated = with_updated_domain(
            policy,
            qps_multiplier=multiplier,
            last_transport_feedback_window_end_ms=feedback.window_end_ms,
        )
        self._store.upsert_domain_policy(updated)
        return DomainPolicyApplication(policy=updated, status="applied")

    def _new_domain_policy(self, domain: str) -> DomainPolicy:
        default = self._store.get_domain_policy("*")
        timestamp = _now()
        if default is None:
            return DomainPolicy(
                domain=domain,
                created_at=timestamp,
                updated_at=timestamp,
            )
        return DomainPolicy(
            domain=domain,
            weight=default.weight,
            qps=default.qps,
            token_bucket_cap=default.token_bucket_cap,
            created_at=timestamp,
            updated_at=timestamp,
        )


def _link_change_rate(feedback: SeedFreshnessFeedback) -> float:
    total = feedback.new_link_count + feedback.removed_link_count + feedback.stable_link_count
    if total <= 0:
        return 0.0
    return (feedback.new_link_count + feedback.removed_link_count) / total


def _interval_for_change_rate(minimum: float, maximum: float, link_change_rate: float) -> float:
    if link_change_rate >= 0.30:
        return minimum
    if link_change_rate >= 0.10:
        return min(maximum, max(minimum, minimum * 2))
    if link_change_rate >= 0.02:
        return min(maximum, max(minimum, minimum * 6))
    return min(maximum, max(minimum, minimum * 24))


def _now() -> float:
    return datetime.now(timezone.utc).timestamp()
