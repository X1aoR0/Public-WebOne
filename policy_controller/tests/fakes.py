from __future__ import annotations

from policy_controller.models import DomainPolicy, SeedPolicy


class FakePolicyStore:
    def __init__(self) -> None:
        self.seeds: dict[str, SeedPolicy] = {}
        self.domains: dict[str, DomainPolicy] = {
            "*": DomainPolicy(domain="*"),
        }

    def upsert_seed(self, seed: SeedPolicy) -> None:
        self.seeds[seed.url_hash] = seed

    def get_seed(self, url_hash: str) -> SeedPolicy | None:
        return self.seeds.get(url_hash)

    def list_due_seeds(self, now: float, limit: int) -> list[SeedPolicy]:
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        due = [seed for seed in self.seeds.values() if seed.next_fetch_at <= now]
        return sorted(due, key=lambda seed: (seed.next_fetch_at, seed.domain, seed.url_hash))[:limit]

    def schedule_seed_revisit(
        self,
        url_hash: str,
        *,
        expected_next_fetch_at: float,
        next_fetch_at: float,
        updated_at: float,
    ) -> bool:
        seed = self.seeds.get(url_hash)
        if seed is None or seed.next_fetch_at != expected_next_fetch_at:
            return False
        self.seeds[url_hash] = seed.__class__(
            **{
                **seed.to_dict(),
                "next_fetch_at": next_fetch_at,
                "updated_at": updated_at,
            }
        )
        return True

    def upsert_domain_policy(self, policy: DomainPolicy) -> None:
        self.domains[policy.domain] = policy

    def get_domain_policy(self, domain: str) -> DomainPolicy | None:
        return self.domains.get(domain)
