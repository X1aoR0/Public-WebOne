"""Policy Controller persistent store interface."""

from __future__ import annotations

from typing import Protocol

from policy_controller.models import DomainPolicy, SeedPolicy


class PolicyStore(Protocol):
    """Policy Controller 的策略存储接口。"""

    def upsert_seed(self, seed: SeedPolicy) -> None:
        """创建或更新 seed policy。"""
        ...

    def get_seed(self, url_hash: str) -> SeedPolicy | None:
        """按 URL hash 读取 seed policy。"""
        ...

    def list_due_seeds(self, now: float, limit: int) -> list[SeedPolicy]:
        """列出已经到达 next_fetch_at 的 active seed。"""
        ...

    def schedule_seed_revisit(
        self,
        url_hash: str,
        *,
        expected_next_fetch_at: float,
        next_fetch_at: float,
        updated_at: float,
    ) -> bool:
        """Seed 写入 Frontier 后，按当前 next_fetch_at 推进下次重访时间。"""
        ...

    def upsert_domain_policy(self, policy: DomainPolicy) -> None:
        """创建或更新 domain policy。"""
        ...

    def get_domain_policy(self, domain: str) -> DomainPolicy | None:
        """读取 domain policy。"""
        ...
