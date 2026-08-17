"""Frontier worker 的轻量 liveness HTTP 端点。

Frontier worker 是纯后台 loop，没有业务 HTTP 端口。Dashboard 通过这个
/health 端点探测进程是否仍在运行；loop 失败会让 worker 进程整体退出，
探测也会随之失败。
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread


def make_liveness_handler(service_name: str):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - stdlib API.
            if self.path.split("?", 1)[0] != "/health":
                self._json(404, {"error": "not_found"})
                return
            self._json(200, {"status": "ok", "service": service_name})

        def log_message(self, _format: str, *_args: object) -> None:
            return

        def _json(self, status: int, payload: dict[str, object]) -> None:
            body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return Handler


def start_liveness_server(host: str, port: int, *, service_name: str) -> ThreadingHTTPServer:
    """在后台 daemon 线程上启动 liveness HTTP server 并返回它。"""
    server = ThreadingHTTPServer((host, port), make_liveness_handler(service_name))
    thread = Thread(target=server.serve_forever, name=f"{service_name}-liveness", daemon=True)
    thread.start()
    return server
