"""Load Redis Lua scripts packaged with the Frontier module."""

from __future__ import annotations

from importlib.resources import files


def _load_script(name: str) -> str:
    return files("frontier.store.redis.lua").joinpath(name).read_text(encoding="utf-8")


ENQUEUE_READY_SCRIPT = _load_script("enqueue_ready.lua")
ENQUEUE_SEED_TASK_SCRIPT = _load_script("enqueue_seed_task.lua")
MARK_RESULT_SCRIPT = _load_script("mark_result.lua")
PROMOTE_DUE_SCRIPT = _load_script("promote_due.lua")
PREPARE_DISPATCH_SCRIPT = _load_script("prepare_dispatch.lua")
RECLAIM_DISPATCH_SCRIPT = _load_script("reclaim_dispatch.lua")
RELEASE_DISPATCH_SCRIPT = _load_script("release_dispatch.lua")
WAKE_DUE_DOMAINS_SCRIPT = _load_script("wake_due_domains.lua")
