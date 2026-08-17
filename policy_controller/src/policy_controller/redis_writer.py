"""把 Policy Controller 的 due seed 写入 Frontier Redis 队列。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from frontier.models import FrontierTask
from frontier.store.redis import RedisFrontierStore

from policy_controller.models import DomainPolicy, SeedPolicy


@dataclass(frozen=True)
class RedisSeedWrite:
    """单个 seed 写入结果。"""

    seed: SeedPolicy
    status: str
    frontier_status: str | None = None


@dataclass(frozen=True)
class RedisDomainPolicyWrite:
    """单个 domain policy 写入结果。"""

    policy: DomainPolicy
    status: str


class FrontierRedisWriter:
    """直接复用 Frontier Redis Store，把策略写入 Frontier 运行态。"""

    def __init__(self, frontier_store: RedisFrontierStore) -> None:
        self._frontier_store = frontier_store

    def sync_seed(self, seed: SeedPolicy, *, now: float | None = None) -> RedisSeedWrite:
        """把一个 seed 写入 Frontier 队列；已在运行态则跳过。"""

        timestamp = _now() if now is None else now
        task = FrontierTask(
            original_url=seed.normalized_url,
            normalized_url=seed.normalized_url,
            url_hash=seed.url_hash,
            domain=seed.domain,
            next_fetch_at=seed.next_fetch_at,
            last_fetch_at=seed.last_fetch_at,
        )
        enqueued = self._frontier_store.enqueue_seed_task(task, now=timestamp)
        if enqueued is None:
            return RedisSeedWrite(seed=seed, status="already_scheduled")
        return RedisSeedWrite(
            seed=seed,
            status="enqueued",
            frontier_status=enqueued.status.value,
        )

    def sync_domain_policy(self, policy: DomainPolicy) -> RedisDomainPolicyWrite:
        """把 domain policy 写入 Frontier 的调度权重和 token bucket。"""

        self._frontier_store.set_domain_policy(
            policy.domain,
            weight=policy.weight,
            qps=policy.effective_qps,
            token_bucket_cap=policy.token_bucket_cap,
            configured_qps=policy.qps,
            base_qps=policy.base_qps,
            quality_factor=policy.quality_factor,
            transport_multiplier=policy.qps_multiplier,
        )
        return RedisDomainPolicyWrite(policy=policy, status="applied")


def _now() -> float:
    return datetime.now(timezone.utc).timestamp()
