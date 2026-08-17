#!/usr/bin/env python3
"""运行 Fetcher worker，失败退出后记录事件并自动重启。"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


stop_requested = False
child: subprocess.Popen[bytes] | None = None
received_signal: int | None = None


def handle_signal(signum: int, frame: object) -> None:
    global received_signal, stop_requested
    stop_requested = True
    received_signal = signum
    if child is not None and child.poll() is None:
        os.killpg(child.pid, signum)


def redact_command(command: list[str]) -> list[str]:
    """隐藏命令行中的密码、密钥和 token，避免 Supervisor 日志泄露凭据。"""

    sensitive_flags = {
        "--minio-secret-key",
        "--password",
        "--secret",
        "--token",
    }
    redacted: list[str] = []
    hide_next = False
    for value in command:
        if hide_next:
            redacted.append("<redacted>")
            hide_next = False
            continue
        redacted.append(value)
        hide_next = value in sensitive_flags
    return redacted


def emit_event(log_path: Path, event: str, **attrs: object) -> None:
    payload = {
        "ts": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "service": "fetcher-supervisor",
        "level": "INFO",
        "event": event,
        "message": "",
        "env": os.getenv("WEBONE_ENV", "local"),
        "version": os.getenv("WEBONE_VERSION", "dev"),
        "attrs": attrs,
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    print(encoded, flush=True)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as output:
        output.write(encoded + "\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Restart webone-fetcher after non-zero worker exits.",
    )
    parser.add_argument(
        "--restart-delay-seconds",
        type=float,
        default=1.0,
    )
    parser.add_argument(
        "--log-path",
        type=Path,
        default=Path("logs/fetcher-supervisor.jsonl"),
    )
    parser.add_argument("worker_args", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.worker_args and args.worker_args[0] == "--":
        args.worker_args = args.worker_args[1:]
    if not args.worker_args:
        parser.error("worker command arguments are required after --")
    if args.restart_delay_seconds < 0:
        parser.error("--restart-delay-seconds must not be negative")
    return args


def main() -> int:
    global child
    args = parse_args()
    # macOS venv 的 sys.executable 可能解析到 Homebrew 基础 Python；
    # sys.prefix/bin/python 保留当前 venv 的 site-packages。
    venv_python = Path(sys.prefix) / "bin" / "python"
    python = str(venv_python) if venv_python.exists() else sys.executable
    command = [python, "-m", "fetcher.cli", *args.worker_args]
    restart_count = 0

    while not stop_requested:
        started_at = time.monotonic()
        emit_event(
            args.log_path,
            "fetcher_process_started",
            restart_count=restart_count,
            command=redact_command(command),
        )
        # 子进程使用独立进程组，外部停止 Supervisor 时由 handle_signal 明确转发；
        # Fetcher 自身被其它信号杀死时仍会被识别为失败并重启。
        child = subprocess.Popen(command, start_new_session=True)
        exit_code = child.wait()
        uptime_seconds = round(time.monotonic() - started_at, 3)
        child = None

        stopped_by_signal = received_signal is not None
        if stop_requested or stopped_by_signal or exit_code == 0:
            emit_event(
                args.log_path,
                "fetcher_process_stopped",
                exit_code=exit_code,
                signal=received_signal or (-exit_code if exit_code < 0 else None),
                restart_count=restart_count,
                uptime_seconds=uptime_seconds,
            )
            return 0 if stop_requested or stopped_by_signal else exit_code

        restart_count += 1
        emit_event(
            args.log_path,
            "fetcher_process_restarted",
            exit_code=exit_code,
            restart_count=restart_count,
            uptime_seconds=uptime_seconds,
            restart_delay_seconds=args.restart_delay_seconds,
        )
        deadline = time.monotonic() + args.restart_delay_seconds
        while not stop_requested and time.monotonic() < deadline:
            time.sleep(min(0.1, deadline - time.monotonic()))

    return 0


if __name__ == "__main__":
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    raise SystemExit(main())
