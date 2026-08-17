"""FrontierTask JSON serialization for Redis storage."""

from __future__ import annotations

import json
from dataclasses import fields
from typing import Any

from frontier.models import FrontierTask, URLTaskStatus


def task_to_json(task: FrontierTask) -> str:
    """把 FrontierTask 编码成 Redis 中保存的 JSON。"""
    return json.dumps(task.to_dict(), ensure_ascii=False, sort_keys=True)


def task_from_json(raw: str) -> FrontierTask:
    """从 Redis JSON 恢复 FrontierTask，并忽略未知扩展字段。"""
    payload: dict[str, Any] = json.loads(raw)
    allowed = {field.name for field in fields(FrontierTask)}
    data = {key: value for key, value in payload.items() if key in allowed}
    data["status"] = URLTaskStatus(data.get("status", URLTaskStatus.READY))
    return FrontierTask(**data)
