"""Frontier 结构化 JSONL 日志工具。"""

from __future__ import annotations

from datetime import UTC, datetime
import json
import os
from pathlib import Path
from typing import Any


DEFAULT_LOG_PATH = Path("logs/frontier.jsonl")


def emit_event(
    event: str,
    *,
    level: str = "INFO",
    message: str = "",
    trace_id: str | None = None,
    url_hash: str | None = None,
    domain: str | None = None,
    error_type: str | None = None,
    attrs: dict[str, Any] | None = None,
    **fields: Any,
) -> None:
    """写入一条 Frontier JSONL 日志。

    默认写入 `logs/frontier.jsonl`，由 Vector 采集。设置
    `WEBONE_FRONTIER_LOG_DISABLED=1` 可在测试或特殊脚本里关闭。
    """

    if os.getenv("WEBONE_FRONTIER_LOG_DISABLED") == "1":
        return

    payload: dict[str, Any] = {
        "ts": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "service": "frontier",
        "level": level.upper(),
        "event": event,
        "message": message,
        "trace_id": trace_id or "",
        "env": os.getenv("WEBONE_ENV", "local"),
        "version": os.getenv("WEBONE_VERSION", "dev"),
    }
    if url_hash:
        payload["url_hash"] = url_hash
    if domain:
        payload["domain"] = domain
    if error_type:
        payload["error_type"] = error_type
    for key, value in fields.items():
        if value is not None:
            payload[key] = value
    if attrs:
        payload["attrs"] = attrs

    log_path = Path(os.getenv("WEBONE_FRONTIER_LOG_PATH", str(DEFAULT_LOG_PATH)))
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True))
        handle.write("\n")
