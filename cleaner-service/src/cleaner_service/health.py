"""Lightweight HTTP health endpoint for cleaner-service."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from cleaner_service.config import CleanerServiceConfig


class HealthState:
    def __init__(self, config: CleanerServiceConfig) -> None:
        self._lock = threading.Lock()
        self._payload: dict[str, Any] = {
            "status": "ok",
            "service": "cleaner-service",
            "env": config.env,
            "topic": config.crawl_results_topic,
            "group_id": config.group_id,
            "bucket": config.minio_bucket,
            "llm_model": config.llm_model,
            "llm_configured": bool(config.llm_api_key),
            "last_result": None,
        }

    def update(self, result: dict[str, Any]) -> None:
        with self._lock:
            self._payload["last_result"] = result

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._payload)


def start_health_server(config: CleanerServiceConfig) -> tuple[ThreadingHTTPServer, threading.Thread, HealthState]:
    state = HealthState(config)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - http.server API
            if self.path not in {"/health", "/healthz"}:
                self.send_error(404)
                return
            body = (json.dumps(state.snapshot(), ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - http.server API
            return

    server = ThreadingHTTPServer((config.health_bind_host, config.health_port), Handler)
    thread = threading.Thread(target=server.serve_forever, name="cleaner-health", daemon=True)
    thread.start()
    return server, thread, state
