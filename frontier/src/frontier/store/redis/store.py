"""Redis-backed Frontier state store."""

from __future__ import annotations

import json
import time

from redis import Redis

from frontier.models import (
    DispatchedTask,
    FrontierTask,
    ReclaimResult,
    URLTaskStatus,
)
from frontier.store.redis.serialization import task_from_json, task_to_json
from frontier.store.redis.scripts import (
    ENQUEUE_READY_SCRIPT,
    ENQUEUE_SEED_TASK_SCRIPT,
    MARK_RESULT_SCRIPT,
    PREPARE_DISPATCH_SCRIPT,
    PROMOTE_DUE_SCRIPT,
    RECLAIM_DISPATCH_SCRIPT,
    RELEASE_DISPATCH_SCRIPT,
    WAKE_DUE_DOMAINS_SCRIPT,
)


class RedisFrontierStore:
    """FrontierStore 的 Redis 实现。"""
    _STRICT_PRIORITY_MODE = "strict-weight-priority-v1"

    def __init__(self, redis_url: str = "redis://localhost:6379/0", namespace: str = "webone:frontier") -> None:
        self._redis = Redis.from_url(redis_url, decode_responses=True)
        self._namespace = namespace

    def add_seen(self, url_hash: str) -> bool:
        """记录 URL hash；Redis SADD 返回 1 表示首次出现。"""
        return self._redis.sadd(self._key("seen_urls"), url_hash) == 1

    def save_task(self, task: FrontierTask) -> None:
        """保存或更新 URL 任务元信息。"""
        self._redis.set(self._task_key(task.url_hash), task_to_json(task))

    def schedule_delayed(self, task: FrontierTask) -> None:
        """原子保存 DELAYED 任务，并按 next_fetch_at 写入 delayed_urls ZSET。"""
        if task.status is not URLTaskStatus.DELAYED:
            raise ValueError(f"{task.status.value} task cannot enter delayed queue")
        with self._redis.pipeline(transaction=True) as pipeline:
            pipeline.set(self._task_key(task.url_hash), task_to_json(task))
            pipeline.zadd(self._key("delayed_urls"), {task.url_hash: task.next_fetch_at})
            pipeline.execute()

    def promote_due(self, now: float, limit: int) -> list[FrontierTask]:
        """原子提升一批到期任务，并加入所属 domain 的 READY queue。"""
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        payloads = self._redis.eval(
            PROMOTE_DUE_SCRIPT,
            7,
            self._key("delayed_urls"),
            self._key("active_domains"),
            self._key("domain_weights"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            self._key("domain_wakeup"),
            now,
            limit,
            self._key("url_meta:"),
            self._key("domain_ready:"),
        )
        return [task_from_json(raw) for raw in payloads]

    def enqueue_seed_task(self, task: FrontierTask, now: float) -> FrontierTask | None:
        """把 Policy Controller 到期 seed 原子放入 READY/DELAYED 队列。"""
        raw = self._redis.eval(
            ENQUEUE_SEED_TASK_SCRIPT,
            12,
            self._task_key(task.url_hash),
            self._key("delayed_urls"),
            self._key(f"domain_ready:{task.domain}"),
            self._key("active_domains"),
            self._key("seen_urls"),
            self._key("dead_urls"),
            self._key("dispatched_urls"),
            self._key("domain_weights"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            self._key("domain_wakeup"),
            task_to_json(task),
            now,
            task.url_hash,
            task.domain,
        )
        if raw is None:
            return None
        return task_from_json(raw)

    def enqueue_ready(self, url_hash: str) -> None:
        """把 READY URL 放入所属 domain 的 URL 优先队列。"""
        task = self._require_task(url_hash)
        if task.status is not URLTaskStatus.READY:
            raise ValueError(f"{task.status.value} task cannot enter ready queue")
        ready = task.transition_to_ready()
        self._enqueue_ready_task(ready)

    def set_domain_weight(self, domain: str, weight: float) -> None:
        """设置 domain 严格优先级；weight 越大越先派发。"""
        if not domain:
            raise ValueError("domain must be non-empty")
        if weight <= 0:
            raise ValueError("weight must be greater than zero")
        self._redis.hset(self._key("domain_weights"), domain, weight)
        self._refresh_active_priorities(domain)

    def set_domain_rate(self, domain: str, qps: float, token_bucket_cap: float) -> None:
        """设置 domain 的 Token Bucket 补充速率和桶容量。"""
        self._validate_domain_policy_values(domain, qps=qps, token_bucket_cap=token_bucket_cap)
        state = self._load_token_bucket_state(domain, token_bucket_cap)
        state["tokens"] = min(state["tokens"], token_bucket_cap)
        with self._redis.pipeline(transaction=True) as pipeline:
            pipeline.hset(self._key("domain_qps"), domain, qps)
            pipeline.hset(self._key("domain_token_bucket_cap"), domain, token_bucket_cap)
            pipeline.hset(
                self._key("domain_token_bucket_state"),
                domain,
                json.dumps(state, sort_keys=True),
            )
            pipeline.execute()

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
        """在一个 Redis 事务中原子更新 domain 的完整在线策略。"""

        if weight <= 0:
            raise ValueError("weight must be greater than zero")
        self._validate_domain_policy_values(domain, qps=qps, token_bucket_cap=token_bucket_cap)
        state = self._load_token_bucket_state(domain, token_bucket_cap)
        state["tokens"] = min(state["tokens"], token_bucket_cap)
        with self._redis.pipeline(transaction=True) as pipeline:
            pipeline.hset(self._key("domain_weights"), domain, weight)
            pipeline.hset(self._key("domain_qps"), domain, qps)
            pipeline.hset(self._key("domain_token_bucket_cap"), domain, token_bucket_cap)
            if configured_qps is not None:
                pipeline.hset(self._key("domain_configured_qps"), domain, configured_qps)
            if base_qps is not None:
                pipeline.hset(self._key("domain_base_qps"), domain, base_qps)
            if quality_factor is not None:
                pipeline.hset(self._key("domain_quality_factor"), domain, quality_factor)
            if transport_multiplier is not None:
                pipeline.hset(self._key("domain_transport_multiplier"), domain, transport_multiplier)
            pipeline.hset(
                self._key("domain_token_bucket_state"),
                domain,
                json.dumps(state, sort_keys=True),
            )
            pipeline.execute()
        self._refresh_active_priorities(domain)

    @staticmethod
    def _validate_domain_policy_values(
        domain: str,
        *,
        qps: float,
        token_bucket_cap: float,
    ) -> None:
        if not domain:
            raise ValueError("domain must be non-empty")
        if qps <= 0:
            raise ValueError("qps must be greater than zero")
        if token_bucket_cap < 1:
            raise ValueError("token_bucket_cap must be at least one")

    def wake_due_domains(self, now: float, limit: int) -> list[str]:
        """把 token 已恢复的 domain 重新放回 active_domains。"""
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        return self._redis.eval(
            WAKE_DUE_DOMAINS_SCRIPT,
            6,
            self._key("domain_wakeup"),
            self._key("active_domains"),
            self._key("domain_weights"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            now,
            limit,
            self._key("domain_ready:"),
        )

    def dequeue_ready(self) -> FrontierTask | None:
        """按 Domain weight 严格优先级取出下一个待派发任务。"""
        dispatched = self.prepare_dispatch(
            dispatcher_id="local-dispatcher",
            task_id="local-task",
            dispatched_at=0,
        )
        return dispatched.task if dispatched else None

    def prepare_dispatch(self, dispatcher_id: str, task_id: str, dispatched_at: float) -> DispatchedTask | None:
        """原子执行 Domain 严格优先级选择、URL 选择和任务派发。"""
        raw = self._prepare_dispatch_script(dispatcher_id, task_id, dispatched_at)
        if raw is None:
            return None
        dispatched_task = task_from_json(raw)
        return DispatchedTask(
            task=dispatched_task,
            task_id=task_id,
            dispatcher_id=dispatcher_id,
            dispatched_at=dispatched_task.dispatched_at or dispatched_at,
        )

    def get_task(self, url_hash: str) -> FrontierTask | None:
        """按 URL hash 读取任务元信息。"""
        raw = self._redis.get(self._task_key(url_hash))
        if raw is None:
            return None
        return task_from_json(raw)

    def mark_done(
        self,
        url_hash: str,
        last_fetch_at: float | None = None,
        *,
        task_id: str | None = None,
    ) -> FrontierTask | None:
        """把 dispatched 任务标记为 done。"""
        raw = self._mark_result(
            url_hash=url_hash,
            task_id=task_id,
            action="done",
            last_fetch_at=last_fetch_at,
        )
        if raw is None:
            return None
        return task_from_json(raw)
    def mark_dead(
        self,
        url_hash: str,
        reason: str | None = None,
        *,
        retry_count: int | None = None,
        task_id: str | None = None,
    ) -> FrontierTask | None:
        """把任务标记为 dead。"""
        raw = self._mark_result(
            url_hash=url_hash,
            task_id=task_id,
            action="dead",
            reason=reason,
            retry_count=retry_count,
        )
        if raw is None:
            return None
        return task_from_json(raw)

    def task_matches(self, url_hash: str, task_id: str) -> bool:
        """判断结果事件是否匹配当前 dispatched 任务的 task。"""
        task = self.get_task(url_hash)
        return task is not None and task.status is URLTaskStatus.DISPATCHED and task.task_id == task_id

    def release_dispatch(
        self,
        url_hash: str,
        task_id: str,
        reason: str | None = None,
        *,
        retry_count: int | None = None,
    ) -> FrontierTask | None:
        """原子校验 task_id，并把可重试任务释放回 READY queue。"""
        raw = self._redis.eval(
            RELEASE_DISPATCH_SCRIPT,
            8,
            self._task_key(url_hash),
            self._key("dispatched_urls"),
            self._key("active_domains"),
            self._key("domain_weights"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            self._key("domain_wakeup"),
            task_id,
            url_hash,
            reason or "",
            self._key("domain_ready:"),
            time.time(),
            "" if retry_count is None else retry_count,
        )
        if raw is None:
            return None
        return task_from_json(raw)

    def reclaim_expired_dispatched(self, now: float, timeout_seconds: int, max_retries: int) -> ReclaimResult:
        """回收超时未完成的 dispatched 任务；第一版直接扫描 dispatched_urls。"""
        reclaimed_tasks: list[FrontierTask] = []
        dead_tasks: list[FrontierTask] = []

        for url_hash in self._redis.smembers(self._key("dispatched_urls")):
            task = self.get_task(url_hash)
            if not _is_expired_dispatched(task, now, timeout_seconds):
                continue

            raw = self._redis.eval(
                RECLAIM_DISPATCH_SCRIPT,
                10,
                self._task_key(url_hash),
                self._key("dispatched_urls"),
                self._key("dead_urls"),
                self._key(f"domain_ready:{task.domain}"),
                self._key("active_domains"),
                self._key("domain_weights"),
                self._key("domain_qps"),
                self._key("domain_token_bucket_cap"),
                self._key("domain_token_bucket_state"),
                self._key("domain_wakeup"),
                task.task_id or "",
                now,
                timeout_seconds,
                max_retries,
                url_hash,
            )
            if raw is None:
                continue
            payload = json.loads(raw)
            updated = task_from_json(json.dumps(payload["task"], sort_keys=True))
            if payload["status"] == "dead":
                dead_tasks.append(updated)
            else:
                reclaimed_tasks.append(updated)

        return ReclaimResult(reclaimed_tasks=reclaimed_tasks, dead_tasks=dead_tasks)

    def clear_namespace(self) -> None:
        """清理当前 namespace 下的所有 key，仅供本地集成测试使用。"""
        pattern = self._key("*")
        keys = list(self._redis.scan_iter(pattern))
        if keys:
            self._redis.delete(*keys)

    def ping(self) -> bool:
        """检查 Redis 连接是否可用。"""
        return bool(self._redis.ping())

    def _require_task(self, url_hash: str) -> FrontierTask:
        task = self.get_task(url_hash)
        if task is None:
            raise KeyError(f"unknown url hash: {url_hash}")
        return task

    def _task_key(self, url_hash: str) -> str:
        return self._key(f"url_meta:{url_hash}")

    def _enqueue_ready_task(self, task: FrontierTask) -> None:
        self._redis.eval(
            ENQUEUE_READY_SCRIPT,
            8,
            self._task_key(task.url_hash),
            self._key(f"domain_ready:{task.domain}"),
            self._key("active_domains"),
            self._key("domain_weights"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            self._key("domain_wakeup"),
            task_to_json(task),
            0.0,
            task.url_hash,
            task.domain,
            time.time(),
        )

    def _prepare_dispatch_script(
        self,
        dispatcher_id: str,
        task_id: str,
        dispatched_at: float,
    ) -> str | None:
        self._ensure_strict_priority_mode()
        return self._redis.eval(
            PREPARE_DISPATCH_SCRIPT,
            7,
            self._key("active_domains"),
            self._key("domain_weights"),
            self._key("dispatched_urls"),
            self._key("domain_qps"),
            self._key("domain_token_bucket_cap"),
            self._key("domain_token_bucket_state"),
            self._key("domain_wakeup"),
            dispatcher_id,
            task_id,
            dispatched_at,
            self._key("url_meta:"),
            self._key("domain_ready:"),
        )

    def _mark_result(
        self,
        *,
        url_hash: str,
        task_id: str | None,
        action: str,
        last_fetch_at: float | None = None,
        reason: str | None = None,
        retry_count: int | None = None,
    ) -> str | None:
        return self._redis.eval(
            MARK_RESULT_SCRIPT,
            3,
            self._task_key(url_hash),
            self._key("dispatched_urls"),
            self._key("dead_urls"),
            task_id or "",
            action,
            "" if last_fetch_at is None else last_fetch_at,
            reason or "",
            "" if retry_count is None else retry_count,
            url_hash,
        )

    def _ensure_strict_priority_mode(self) -> None:
        """将旧 virtual-finish score 一次性迁移为严格 weight priority。"""

        mode_key = self._key("scheduler_mode")
        if self._redis.get(mode_key) == self._STRICT_PRIORITY_MODE:
            return
        domains = self._redis.zrange(self._key("active_domains"), 0, -1)
        weights = self._redis.hgetall(self._key("domain_weights"))
        default_weight = float(weights.get("*", 1.0))
        for start in range(0, len(domains), 1_000):
            mapping = {
                domain: float(weights.get(domain, default_weight))
                for domain in domains[start:start + 1_000]
            }
            if mapping:
                self._redis.zadd(self._key("active_domains"), mapping)
        self._redis.set(mode_key, self._STRICT_PRIORITY_MODE)

    def _refresh_active_priorities(self, domain: str) -> None:
        """Policy 更新后同步仍在 active ZSET 中的 priority score。"""

        active_key = self._key("active_domains")
        weights_key = self._key("domain_weights")
        if domain != "*":
            if self._redis.zscore(active_key, domain) is not None:
                weight = float(self._redis.hget(weights_key, domain) or 1.0)
                self._redis.zadd(active_key, {domain: weight})
            return
        weights = self._redis.hgetall(weights_key)
        default_weight = float(weights.get("*", 1.0))
        domains = self._redis.zrange(active_key, 0, -1)
        explicit = set(weights) - {"*"}
        mapping = {
            active_domain: default_weight
            for active_domain in domains
            if active_domain not in explicit
        }
        if mapping:
            self._redis.zadd(active_key, mapping)

    def _key(self, name: str) -> str:
        return f"{self._namespace}:{name}"

    def _load_token_bucket_state(self, domain: str, token_bucket_cap: float) -> dict[str, float]:
        raw_state = self._redis.hget(self._key("domain_token_bucket_state"), domain)
        if raw_state is None:
            return {"last_refill_at": 0.0, "tokens": token_bucket_cap}
        payload = json.loads(raw_state)
        return {
            "last_refill_at": float(payload.get("last_refill_at", 0.0)),
            "tokens": float(payload.get("tokens", token_bucket_cap)),
        }


# 判断任务是否超时
def _is_expired_dispatched(task: FrontierTask | None, now: float, timeout_seconds: int) -> bool:
    return (
        # 处于DISPATCHED 状态，存在 dispatched_at，派发时间超过 timeout 秒数
        task is not None
        and task.status is URLTaskStatus.DISPATCHED
        and task.dispatched_at is not None
        and now - task.dispatched_at >= timeout_seconds
    )
