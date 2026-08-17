from __future__ import annotations

import json
import uuid
from dataclasses import replace

import pytest

from frontier.models import FrontierTask, URLTaskStatus
from frontier.store.redis import RedisFrontierStore, task_from_json, task_to_json
from frontier.scheduler import FrontierScheduler

pytest.importorskip("redis")


@pytest.fixture()
def redis_store() -> RedisFrontierStore:
    store = RedisFrontierStore(namespace=f"webone:test:{uuid.uuid4().hex}")
    try:
        store.ping()
    except Exception as exc:  # pragma: no cover - depends on local Redis service
        pytest.skip(f"Redis is not available: {exc}")
    yield store
    store.clear_namespace()


def make_task(url_hash: str = "hash-1") -> FrontierTask:
    return FrontierTask(
        original_url="https://Example.com/a?utm_source=x&id=1#top",
        normalized_url="https://example.com/a?id=1",
        url_hash=url_hash,
        domain="example.com",
        next_fetch_at=123.0,
    )


def test_redis_add_seen_returns_false_for_duplicate_hash(redis_store: RedisFrontierStore) -> None:
    assert redis_store.add_seen("hash-1") is True
    assert redis_store.add_seen("hash-1") is False


def test_task_json_round_trip_preserves_scheduling_fields() -> None:
    task = make_task()

    restored = task_from_json(task_to_json(task))

    assert restored == task
    assert restored.status is URLTaskStatus.READY
    assert restored.next_fetch_at == 123.0
    assert restored.last_fetch_at is None


def test_redis_prepare_dispatch_updates_task(redis_store: RedisFrontierStore) -> None:
    task = make_task()

    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch(
        dispatcher_id="dispatcher-1",
        task_id="task-1",
        dispatched_at=123.0,
    )

    assert dispatched is not None
    assert dispatched.task.status is URLTaskStatus.DISPATCHED
    assert dispatched.task.next_fetch_at == 123.0
    assert dispatched.task.dispatcher_id == "dispatcher-1"
    assert dispatched.task.task_id == "task-1"
    assert dispatched.task.dispatched_at == 123.0
    assert redis_store.task_matches(task.url_hash, "task-1") is True
    assert redis_store.task_matches(task.url_hash, "old-task") is False


def test_redis_same_domain_dispatches_stable_url_hash_order(redis_store: RedisFrontierStore) -> None:
    low = make_task("hash-low")
    high = make_task("hash-high")
    redis_store.save_task(low)
    redis_store.save_task(high)
    redis_store.enqueue_ready(low.url_hash)
    redis_store.enqueue_ready(high.url_hash)

    first = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)
    second = redis_store.prepare_dispatch("dispatcher-1", "task-2", 101.0)

    assert first is not None
    assert second is not None
    assert first.task.url_hash == "hash-low"
    assert second.task.url_hash == "hash-high"


def test_redis_higher_weight_domain_dispatches_first_while_it_has_tokens(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_weight("a.com", 4.0)
    redis_store.set_domain_weight("b.com", 1.0)
    for index in range(5):
        for domain in ("a.com", "b.com"):
            task = replace(make_task(f"{domain}-{index}"), domain=domain)
            redis_store.save_task(task)
            redis_store.enqueue_ready(task.url_hash)

    domains = []
    for index in range(5):
        dispatched = redis_store.prepare_dispatch(
            "dispatcher-1",
            f"task-{index}",
            100.0 + index,
        )
        assert dispatched is not None
        domains.append(dispatched.task.domain)

    assert domains == ["a.com"] * 5


def test_redis_token_bucket_skips_domain_until_token_recovers(redis_store: RedisFrontierStore) -> None:
    redis_store.set_domain_rate("a.com", qps=1.0, token_bucket_cap=1.0)
    for url_hash, domain in (
        ("a-1", "a.com"),
        ("a-2", "a.com"),
        ("b-1", "b.com"),
    ):
        task = replace(make_task(url_hash), domain=domain)
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    first = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)
    second = redis_store.prepare_dispatch("dispatcher-1", "task-2", 100.0)
    not_ready = redis_store.prepare_dispatch("dispatcher-1", "task-3", 100.5)
    raw_state = redis_store._redis.hget(  # noqa: SLF001 - verifies Redis bucket state shape.
        redis_store._key("domain_token_bucket_state"),  # noqa: SLF001
        "a.com",
    )
    woken = redis_store.wake_due_domains(now=101.0, limit=10)
    third = redis_store.prepare_dispatch("dispatcher-1", "task-4", 101.0)

    assert first is not None
    assert first.task.domain == "b.com"
    assert second is not None
    assert second.task.domain == "a.com"
    assert not_ready is None
    assert raw_state is not None
    assert set(json.loads(raw_state)) == {"last_refill_at", "tokens"}
    assert woken == ["a.com"]
    assert third is not None
    assert third.task.domain == "a.com"
    assert third.task.url_hash in {"a-1", "a-2"}


def test_redis_high_priority_domain_yields_without_token_and_leads_after_wakeup(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_policy("high.com", weight=10.0, qps=1.0, token_bucket_cap=1.0)
    redis_store.set_domain_policy("low.com", weight=1.0, qps=10.0, token_bucket_cap=10.0)
    for url_hash, domain in (
        ("high-1", "high.com"),
        ("high-2", "high.com"),
        ("low-1", "low.com"),
    ):
        task = replace(make_task(url_hash), domain=domain)
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    high_first = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)
    low_while_sleeping = redis_store.prepare_dispatch("dispatcher-1", "task-2", 100.0)
    woken = redis_store.wake_due_domains(now=101.0, limit=10)
    high_after_wakeup = redis_store.prepare_dispatch("dispatcher-1", "task-3", 101.0)

    assert high_first is not None
    assert high_first.task.domain == "high.com"
    assert low_while_sleeping is not None
    assert low_while_sleeping.task.domain == "low.com"
    assert woken == ["high.com"]
    assert high_after_wakeup is not None
    assert high_after_wakeup.task.domain == "high.com"


def test_redis_zhihu_priority_leads_many_default_domains_after_each_token(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_policy(
        "www.zhihu.com",
        weight=10.0,
        qps=1.0 / 30.0,
        token_bucket_cap=1.0,
    )
    for index in range(500):
        task = replace(
            make_task(f"default-{index:04d}"),
            domain=f"default-{index:04d}.example",
        )
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)
    for index in range(2):
        task = replace(
            make_task(f"zhihu-{index}"),
            domain="www.zhihu.com",
        )
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    first = redis_store.prepare_dispatch("dispatcher-1", "zhihu-first", 100.0)
    default_while_zhihu_sleeps = redis_store.prepare_dispatch(
        "dispatcher-1",
        "default-task",
        100.0,
    )
    woken = redis_store.wake_due_domains(now=130.0, limit=10)
    second = redis_store.prepare_dispatch("dispatcher-1", "zhihu-second", 130.0)

    assert first is not None
    assert first.task.domain == "www.zhihu.com"
    assert default_while_zhihu_sleeps is not None
    assert default_while_zhihu_sleeps.task.domain.endswith(".example")
    assert woken == ["www.zhihu.com"]
    assert second is not None
    assert second.task.domain == "www.zhihu.com"


def test_redis_default_star_policy_applies_to_unconfigured_domain(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_weight("*", 4.0)
    redis_store.set_domain_rate("*", qps=1.0, token_bucket_cap=1.0)
    for index in range(2):
        task = replace(make_task(f"a-{index}"), domain="a.com")
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    first = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)
    blocked = redis_store.prepare_dispatch("dispatcher-1", "task-2", 100.0)
    woken = redis_store.wake_due_domains(now=101.0, limit=10)
    second = redis_store.prepare_dispatch("dispatcher-1", "task-3", 101.0)

    assert first is not None
    assert blocked is None
    assert woken == ["a.com"]
    assert second is not None
    assert float(
        redis_store._redis.hget(redis_store._key("domain_weights"), "*")  # noqa: SLF001
    ) == 4.0


def test_redis_domain_rate_must_be_positive(redis_store: RedisFrontierStore) -> None:
    with pytest.raises(ValueError, match="qps must be greater than zero"):
        redis_store.set_domain_rate("example.com", qps=0, token_bucket_cap=1)
    with pytest.raises(ValueError, match="token_bucket_cap must be at least one"):
        redis_store.set_domain_rate("example.com", qps=1, token_bucket_cap=0.5)


def test_redis_set_domain_policy_updates_all_runtime_fields(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_policy(
        "*",
        weight=0.1,
        qps=0.5,
        token_bucket_cap=2.0,
    )

    assert float(redis_store._redis.hget(redis_store._key("domain_weights"), "*")) == 0.1  # noqa: SLF001
    assert float(redis_store._redis.hget(redis_store._key("domain_qps"), "*")) == 0.5  # noqa: SLF001
    assert float(  # noqa: SLF001
        redis_store._redis.hget(redis_store._key("domain_token_bucket_cap"), "*")
    ) == 2.0
    state = json.loads(
        redis_store._redis.hget(redis_store._key("domain_token_bucket_state"), "*")  # noqa: SLF001
    )
    assert state["tokens"] == 2.0


def test_redis_policy_update_refreshes_active_domain_priority(
    redis_store: RedisFrontierStore,
) -> None:
    task = replace(make_task("priority-update"), domain="example.com")
    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)

    redis_store.set_domain_policy(
        "example.com",
        weight=25.0,
        qps=2.0,
        token_bucket_cap=4.0,
    )

    assert float(
        redis_store._redis.zscore(  # noqa: SLF001
            redis_store._key("active_domains"),  # noqa: SLF001
            "example.com",
        )
    ) == 25.0


def test_redis_migrates_existing_active_scores_to_weight_priority(
    redis_store: RedisFrontierStore,
) -> None:
    high = replace(make_task("legacy-high"), domain="high.com")
    low = replace(make_task("legacy-low"), domain="low.com")
    for task in (high, low):
        redis_store.save_task(task)
        redis_store._redis.zadd(  # noqa: SLF001
            redis_store._key(f"domain_ready:{task.domain}"),  # noqa: SLF001
            {task.url_hash: 0},
        )
    redis_store._redis.zadd(  # noqa: SLF001
        redis_store._key("active_domains"),  # noqa: SLF001
        {"high.com": 65.6, "low.com": 65.6},
    )
    redis_store._redis.hset(  # noqa: SLF001
        redis_store._key("domain_weights"),  # noqa: SLF001
        mapping={"*": 1.0, "high.com": 10.0},
    )

    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)

    assert dispatched is not None
    assert dispatched.task.domain == "high.com"
    assert redis_store._redis.get(  # noqa: SLF001
        redis_store._key("scheduler_mode")  # noqa: SLF001
    ) == RedisFrontierStore._STRICT_PRIORITY_MODE  # noqa: SLF001


def test_redis_wake_due_domains_respects_limit_and_due_order(redis_store: RedisFrontierStore) -> None:
    redis_store.set_domain_rate("a.com", qps=1.0, token_bucket_cap=1.0)
    redis_store.set_domain_rate("b.com", qps=1.0, token_bucket_cap=1.0)
    for domain in ("a.com", "b.com"):
        for index in range(2):
            task = replace(make_task(f"{domain}-{index}"), domain=domain)
            redis_store.save_task(task)
            redis_store.enqueue_ready(task.url_hash)
        assert redis_store.prepare_dispatch("dispatcher-1", f"first-{domain}", 100.0) is not None
        assert redis_store.prepare_dispatch("dispatcher-1", f"park-{domain}", 100.0) is None

    first = redis_store.wake_due_domains(now=101.0, limit=1)
    second = redis_store.wake_due_domains(now=101.0, limit=1)

    assert first == ["a.com"]
    assert second == ["b.com"]


def test_redis_wakeup_reschedules_domain_when_token_is_still_unavailable(
    redis_store: RedisFrontierStore,
) -> None:
    task = replace(make_task("early-wakeup"), domain="slow.com")
    redis_store.save_task(task)
    redis_store._redis.zadd(  # noqa: SLF001
        redis_store._key("domain_ready:slow.com"),  # noqa: SLF001
        {task.url_hash: 0},
    )
    redis_store._redis.hset(  # noqa: SLF001
        redis_store._key("domain_weights"),  # noqa: SLF001
        "slow.com",
        10.0,
    )
    redis_store._redis.hset(  # noqa: SLF001
        redis_store._key("domain_qps"),  # noqa: SLF001
        "slow.com",
        0.1,
    )
    redis_store._redis.hset(  # noqa: SLF001
        redis_store._key("domain_token_bucket_cap"),  # noqa: SLF001
        "slow.com",
        1.0,
    )
    redis_store._redis.hset(  # noqa: SLF001
        redis_store._key("domain_token_bucket_state"),  # noqa: SLF001
        "slow.com",
        json.dumps({"tokens": 0.0, "last_refill_at": 100.0}),
    )
    redis_store._redis.zadd(  # noqa: SLF001
        redis_store._key("domain_wakeup"),  # noqa: SLF001
        {"slow.com": 100.0},
    )

    woken = redis_store.wake_due_domains(now=100.0, limit=10)

    assert woken == []
    assert redis_store._redis.zscore(  # noqa: SLF001
        redis_store._key("active_domains"),  # noqa: SLF001
        "slow.com",
    ) is None
    assert float(
        redis_store._redis.zscore(  # noqa: SLF001
            redis_store._key("domain_wakeup"),  # noqa: SLF001
            "slow.com",
        )
    ) == pytest.approx(110.0)


def test_redis_same_priority_domains_follow_redis_reverse_member_order(
    redis_store: RedisFrontierStore,
) -> None:
    old_a = replace(make_task("a-old"), domain="a.com")
    redis_store.save_task(old_a)
    redis_store.enqueue_ready(old_a.url_hash)
    assert redis_store.prepare_dispatch(
        "dispatcher-1",
        "task-a-old",
        100.0,
    ) is not None

    for index in range(4):
        task = replace(make_task(f"b-{index}"), domain="b.com")
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)
        assert redis_store.prepare_dispatch(
            "dispatcher-1",
            f"task-b-{index}",
            101.0 + index,
        ) is not None

    a_first = replace(make_task("a-new-1"), domain="a.com")
    a_second = replace(make_task("a-new-2"), domain="a.com")
    b_new = replace(make_task("b-new"), domain="b.com")
    for task in (a_first, a_second, b_new):
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    domains = []
    for index in range(3):
        dispatched = redis_store.prepare_dispatch(
            "dispatcher-1",
            f"task-new-{index}",
            200.0 + index,
        )
        assert dispatched is not None
        domains.append(dispatched.task.domain)

    assert domains == ["b.com", "a.com", "a.com"]


def test_redis_promote_due_moves_delayed_task_to_ready_queue(redis_store: RedisFrontierStore) -> None:
    delayed = make_task().transition_to_delayed(next_fetch_at=200.0)
    redis_store.schedule_delayed(delayed)

    before_due = redis_store.promote_due(now=199.0, limit=10)
    at_due = redis_store.promote_due(now=200.0, limit=10)

    assert before_due == []
    assert [task.url_hash for task in at_due] == [delayed.url_hash]
    assert at_due[0].status is URLTaskStatus.READY
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", 201.0)
    assert dispatched is not None
    assert dispatched.task.url_hash == delayed.url_hash


def test_redis_promoted_tasks_keep_stable_url_hash_order(redis_store: RedisFrontierStore) -> None:
    low = replace(
        make_task("delayed-low"),
    ).transition_to_delayed(next_fetch_at=200.0)
    high = replace(
        make_task("delayed-high"),
    ).transition_to_delayed(next_fetch_at=200.0)
    redis_store.schedule_delayed(low)
    redis_store.schedule_delayed(high)

    promoted = redis_store.promote_due(now=200.0, limit=10)
    first = redis_store.prepare_dispatch("dispatcher-1", "task-1", 201.0)

    assert len(promoted) == 2
    assert first is not None
    assert first.task.url_hash == "delayed-low"


def test_redis_mark_done_clears_dispatch_fields(redis_store: RedisFrontierStore) -> None:
    task = make_task()

    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", 123.0)
    assert dispatched is not None

    done = redis_store.mark_done(task.url_hash)

    assert done is not None
    assert done.status is URLTaskStatus.DONE
    assert done.dispatcher_id is None
    assert done.task_id is None
    assert redis_store.get_task(task.url_hash) == done


def test_redis_reclaim_expired_dispatched_requeues_task(redis_store: RedisFrontierStore) -> None:
    task = make_task()

    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", dispatched_at=100.0)
    assert dispatched is not None

    result = redis_store.reclaim_expired_dispatched(now=500.0, timeout_seconds=300, max_retries=3)

    assert [task.url_hash for task in result.reclaimed_tasks] == [task.url_hash]
    assert result.dead_tasks == []
    reclaimed = redis_store.get_task(task.url_hash)
    assert reclaimed is not None
    assert reclaimed.status is URLTaskStatus.READY
    assert reclaimed.next_fetch_at == 123.0
    assert reclaimed.retry_count == 1
    assert reclaimed.task_id is None
    assert redis_store.task_matches(task.url_hash, "task-1") is False
    redispatched = redis_store.prepare_dispatch("dispatcher-2", "task-2", dispatched_at=501.0)
    assert redispatched is not None
    assert redispatched.task.task_id == "task-2"


def test_redis_release_dispatch_requeues_matching_dispatched_task(redis_store: RedisFrontierStore) -> None:
    task = make_task()
    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", dispatched_at=100.0)
    assert dispatched is not None

    released = redis_store.release_dispatch(
        task.url_hash,
        "task-1",
        "worker_exception",
        retry_count=1,
    )

    assert released is not None
    assert released.status is URLTaskStatus.READY
    assert released.retry_count == 1
    assert released.last_error == "worker_exception"
    assert released.task_id is None
    assert redis_store.task_matches(task.url_hash, "task-1") is False
    redispatched = redis_store.prepare_dispatch("dispatcher-2", "task-2", dispatched_at=101.0)
    assert redispatched is not None
    assert redispatched.task.url_hash == task.url_hash


def test_redis_release_dispatch_rejects_stale_task_id(redis_store: RedisFrontierStore) -> None:
    task = make_task()
    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-current", dispatched_at=100.0)
    assert dispatched is not None

    released = redis_store.release_dispatch(task.url_hash, "old-task", "produce_failed")

    assert released is None
    assert redis_store.task_matches(task.url_hash, "task-current") is True


def test_redis_reclaim_expired_dispatched_marks_dead_after_max_retries(redis_store: RedisFrontierStore) -> None:
    task = make_task()

    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", dispatched_at=100.0)
    assert dispatched is not None

    result = redis_store.reclaim_expired_dispatched(now=500.0, timeout_seconds=300, max_retries=0)

    assert result.reclaimed_tasks == []
    assert [task.url_hash for task in result.dead_tasks] == [task.url_hash]
    dead = redis_store.get_task(task.url_hash)
    assert dead is not None
    assert dead.status is URLTaskStatus.DEAD
    assert dead.retry_count == 1
    assert dead.last_error == "dispatch_timeout"
    assert dead.task_id is None
    assert redis_store.dequeue_ready() is None


def test_redis_scheduler_round_trip(redis_store: RedisFrontierStore) -> None:
    scheduler = FrontierScheduler(store=redis_store)

    submitted = scheduler.submit("https://Example.com/a?id=1&utm_source=x#top")
    duplicate = scheduler.submit("https://example.com/a?id=1")
    dispatched = scheduler.prepare_dispatch("dispatcher-1")

    assert submitted.task is not None
    assert duplicate.task is None
    assert dispatched is not None
    assert dispatched.task.normalized_url == "https://example.com/a?id=1"
    assert dispatched.task.status is URLTaskStatus.DISPATCHED


def test_redis_enqueue_seed_task_allows_done_seed_to_reenter_ready_queue(redis_store: RedisFrontierStore) -> None:
    task = make_task()
    redis_store.save_task(task)
    redis_store.enqueue_ready(task.url_hash)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-1", 100.0)
    assert dispatched is not None
    done = redis_store.mark_done(task.url_hash)
    assert done is not None

    enqueued = redis_store.enqueue_seed_task(make_task(), now=200.0)

    assert enqueued is not None
    assert enqueued.status is URLTaskStatus.READY
    redispatched = redis_store.prepare_dispatch("dispatcher-2", "task-2", 201.0)
    assert redispatched is not None
    assert redispatched.task.url_hash == task.url_hash


def test_redis_due_seed_gets_one_dispatch_credit_and_leads_its_domain(
    redis_store: RedisFrontierStore,
) -> None:
    redis_store.set_domain_weight("seed.example", 2.0)
    ordinary = replace(make_task("ordinary"), domain="seed.example")
    redis_store.save_task(ordinary)
    redis_store.enqueue_ready(ordinary.url_hash)
    seed = replace(make_task("seed"), domain="seed.example", next_fetch_at=100.0)

    enqueued = redis_store.enqueue_seed_task(seed, now=100.0)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-seed", 100.0)

    assert enqueued is not None
    assert dispatched is not None
    assert dispatched.task.url_hash == seed.url_hash
    assert float(
        redis_store._redis.zscore(  # noqa: SLF001
            redis_store._key("active_domains"),  # noqa: SLF001
            "seed.example",
        )
    ) == pytest.approx(2.0)


def test_redis_enqueue_seed_task_schedules_future_seed_as_delayed(redis_store: RedisFrontierStore) -> None:
    future = replace(make_task(), next_fetch_at=300.0)

    enqueued = redis_store.enqueue_seed_task(future, now=200.0)

    assert enqueued is not None
    assert enqueued.status is URLTaskStatus.DELAYED
    assert redis_store.prepare_dispatch("dispatcher-1", "task-1", 250.0) is None
    promoted = redis_store.promote_due(now=300.0, limit=10)
    assert [task.url_hash for task in promoted] == [future.url_hash]


def test_redis_enqueue_seed_task_rejects_already_active_seed(redis_store: RedisFrontierStore) -> None:
    task = make_task()

    first = redis_store.enqueue_seed_task(task, now=200.0)
    second = redis_store.enqueue_seed_task(task, now=200.0)

    assert first is not None
    assert second is None


def test_redis_existing_ready_seed_is_promoted_ahead_of_ordinary_links(
    redis_store: RedisFrontierStore,
) -> None:
    seed = replace(make_task("seed"), domain="seed.example")
    ordinary = replace(make_task("ordinary"), domain="seed.example")
    for task in (seed, ordinary):
        redis_store.save_task(task)
        redis_store.enqueue_ready(task.url_hash)

    already_scheduled = redis_store.enqueue_seed_task(seed, now=200.0)
    dispatched = redis_store.prepare_dispatch("dispatcher-1", "task-seed", 200.0)

    assert already_scheduled is None
    assert dispatched is not None
    assert dispatched.task.url_hash == seed.url_hash
