from frontier.models import FrontierTask, URLTaskStatus

from policy_controller.redis_writer import FrontierRedisWriter
from policy_controller.models import DomainPolicy, new_seed_policy


class FakeFrontierStore:
    def __init__(self) -> None:
        self.calls: list[tuple[FrontierTask, float]] = []
        self.result: FrontierTask | None = None
        self.policy_calls: list[dict[str, float | str]] = []

    def enqueue_seed_task(self, task: FrontierTask, now: float) -> FrontierTask | None:
        self.calls.append((task, now))
        return self.result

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
    ) -> None:
        self.policy_calls.append(
            {
                "domain": domain,
                "weight": weight,
                "qps": qps,
                "token_bucket_cap": token_bucket_cap,
                "configured_qps": configured_qps or 0.0,
                "base_qps": base_qps or 0.0,
                "quality_factor": quality_factor or 0.0,
                "transport_multiplier": transport_multiplier or 0.0,
            }
        )


def test_redis_writer_converts_seed_to_frontier_task() -> None:
    store = FakeFrontierStore()
    seed = new_seed_policy("https://example.com/news", now=1000.0, cleaner_interval_seconds=3600.0)
    store.result = FrontierTask(
        original_url=seed.normalized_url,
        normalized_url=seed.normalized_url,
        url_hash=seed.url_hash,
        domain=seed.domain,
        status=URLTaskStatus.READY,
    )
    redis_writer = FrontierRedisWriter(store)  # type: ignore[arg-type]

    result = redis_writer.sync_seed(seed, now=1000.0)

    assert result.status == "enqueued"
    assert result.frontier_status == "ready"
    assert len(store.calls) == 1
    task, now = store.calls[0]
    assert now == 1000.0
    assert task.url_hash == seed.url_hash
    assert task.normalized_url == seed.normalized_url


def test_redis_writer_reports_already_scheduled() -> None:
    store = FakeFrontierStore()
    seed = new_seed_policy("https://example.com/news", now=1000.0, cleaner_interval_seconds=3600.0)
    redis_writer = FrontierRedisWriter(store)  # type: ignore[arg-type]

    result = redis_writer.sync_seed(seed, now=1000.0)

    assert result.status == "already_scheduled"
    assert result.frontier_status is None


def test_redis_writer_applies_domain_policy_to_frontier_runtime() -> None:
    store = FakeFrontierStore()
    policy = DomainPolicy(
        domain="example.com",
        weight=2.0,
        qps=10.0,
        token_bucket_cap=8.0,
        quality_factor=0.5,
        qps_multiplier=0.25,
    )
    redis_writer = FrontierRedisWriter(store)  # type: ignore[arg-type]

    result = redis_writer.sync_domain_policy(policy)

    assert result.status == "applied"
    assert store.policy_calls == [
        {
            "domain": "example.com",
            "weight": 2.0,
            "qps": 1.25,
            "token_bucket_cap": 8.0,
            "configured_qps": 10.0,
            "base_qps": 5.0,
            "quality_factor": 0.5,
            "transport_multiplier": 0.25,
        }
    ]
