from __future__ import annotations

import asyncio
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import Any

from fetcher.backend import BackendRegistry
from fetcher.backends.aiohttp import AioHttpBackend
from fetcher.models import CrawlRequest, FetchErrorType
from fetcher.request.signing import HmacHeaderSigner, SignerRegistry, SignRule


def test_register_aiohttp_backend() -> None:
    registry = BackendRegistry()

    registry.register(AioHttpBackend.name, AioHttpBackend)

    assert registry.list_names() == ["aiohttp"]
    assert isinstance(registry.get("aiohttp"), AioHttpBackend)


def test_aiohttp_backend_fetches_page_and_maps_status() -> None:
    server = _TestServer()
    server.start()
    try:
        page_result, missing_result, rate_limited_result, headers_result = asyncio.run(
            _fetch_pages_and_headers(server.base_url)
        )
    finally:
        server.stop()

    assert page_result.success is True
    assert page_result.metadata is not None
    assert page_result.body == _TestHandler.body
    assert str(page_result.metadata.url) == f"{server.base_url}/page"
    assert str(page_result.metadata.final_url) == f"{server.base_url}/page"
    assert page_result.metadata.status_code == 200
    assert "text/html" in page_result.metadata.content_type
    assert page_result.metadata.links == [f"{server.base_url}/next"]
    assert page_result.metadata.error_type is None

    assert missing_result.success is False
    assert missing_result.metadata is not None
    assert missing_result.body is None
    assert missing_result.metadata.status_code == 404
    assert missing_result.metadata.error_type == "not_found"

    assert rate_limited_result.success is False
    assert rate_limited_result.metadata is not None
    assert rate_limited_result.metadata.status_code == 429
    assert rate_limited_result.metadata.error_type == "rate_limited"

    assert headers_result.success is True
    assert headers_result.body is not None
    seen_headers = json.loads(headers_result.body)
    assert seen_headers["user_agent"] == "custom-agent"
    assert seen_headers["accept_language"] == "zh-CN"
    assert seen_headers["signature_ts"] == "1000"
    assert seen_headers["signature_nonce"] == "nonce-1"
    assert seen_headers["signature"] is not None


def test_aiohttp_backend_reuses_session_across_fetches_after_open() -> None:
    server = _TestServer()
    server.start()
    try:
        session_ids, closed_flag = asyncio.run(_fetch_twice_with_open(server.base_url))
    finally:
        server.stop()

    first_session_id, second_session_id = session_ids
    # open() 后两次 fetch 复用同一个 ClientSession（连接池 + keep-alive 生效）。
    assert first_session_id == second_session_id
    # close() 之后共享 session 被释放。
    assert closed_flag is True


async def _fetch_twice_with_open(base_url: str):
    backend = AioHttpBackend()
    await backend.open()
    session = backend._runtime["session"]
    session_ids: list[int] = []

    await backend.fetch(CrawlRequest(url=f"{base_url}/page"))
    session_ids.append(id(backend._runtime["session"]))
    await backend.fetch(CrawlRequest(url=f"{base_url}/page"))
    session_ids.append(id(backend._runtime["session"]))

    await backend.close()
    return session_ids, session.closed


async def _fetch_pages_and_headers(base_url: str):
    backend = AioHttpBackend()
    page_result = await backend.fetch(CrawlRequest(url=f"{base_url}/page"))
    missing_result = await backend.fetch(CrawlRequest(url=f"{base_url}/missing"))
    rate_limited_result = await backend.fetch(CrawlRequest(url=f"{base_url}/rate-limit"))
    registry = SignerRegistry(
        rules=(
            SignRule(
                host=base_url.removeprefix("http://"),
                path_prefix="/headers",
                signer=HmacHeaderSigner(secret="secret", clock=lambda: 1000, nonce_factory=lambda: "nonce-1"),
            ),
        ),
        default_headers={"User-Agent": "WebOneBot/0.1", "Accept-Language": "zh-CN"},
    )
    signed_backend = AioHttpBackend(signer_registry=registry)
    headers_result = await signed_backend.fetch(
        CrawlRequest(
            url=f"{base_url}/headers",
            headers={"User-Agent": "custom-agent"},
        )
    )
    return page_result, missing_result, rate_limited_result, headers_result


class _TestHandler(BaseHTTPRequestHandler):
    body = b'<!doctype html><title>ok</title><a href="/next">next</a>'

    def do_GET(self) -> None:
        if self.path == "/headers":
            body = json.dumps(
                {
                    "user_agent": self.headers.get("User-Agent"),
                    "accept_language": self.headers.get("Accept-Language"),
                    "signature_ts": self.headers.get("X-WebOne-Ts"),
                    "signature_nonce": self.headers.get("X-WebOne-Nonce"),
                    "signature": self.headers.get("X-WebOne-Sign"),
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == "/page":
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(self.body)))
            self.end_headers()
            self.wfile.write(self.body)
            return

        if self.path == "/rate-limit":
            self.send_response(429)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(b'{"ok":false}')
            return

        self.send_response(404)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"missing")

    def log_message(self, format: str, *args: Any) -> None:
        return


class _TestServer:
    def __init__(self) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _TestHandler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        host, port = self._server.server_address
        self.base_url = f"http://{host}:{port}"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
