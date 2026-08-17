from __future__ import annotations

import asyncio
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import Any
from unittest.mock import MagicMock

from fetcher.backend import BackendRegistry
from fetcher.backends import playwright as playwright_module
from fetcher.backends.playwright import PlaywrightBackend
from fetcher.models import CrawlRequest, FetchMode


def test_register_playwright_backend() -> None:
    registry = BackendRegistry()

    registry.register(PlaywrightBackend.name, PlaywrightBackend)

    assert registry.list_names() == ["playwright"]
    assert isinstance(registry.get("playwright"), PlaywrightBackend)


def test_playwright_backend_defaults_to_chrome_cdp_mode() -> None:
    backend = PlaywrightBackend()

    assert backend.mode == "chrome_cdp"
    assert backend.cdp_endpoint == "http://127.0.0.1:9333"


def test_playwright_backend_launches_headless_chromium_for_linux_root(
    monkeypatch,
    tmp_path,
) -> None:
    process = MagicMock()
    popen = MagicMock(return_value=process)
    monkeypatch.setattr(playwright_module.subprocess, "Popen", popen)
    monkeypatch.setattr(playwright_module.os, "name", "posix")
    monkeypatch.setattr(playwright_module.os, "geteuid", lambda: 0)
    backend = PlaywrightBackend(
        executable_path="/usr/bin/chromium",
        cdp_user_data_dir=str(tmp_path),
    )

    assert backend._launch_local_chrome_for_cdp() is process

    command = popen.call_args.args[0]
    assert command[0] == "/usr/bin/chromium"
    assert "--headless=new" in command
    assert "--no-sandbox" in command
    assert "--disable-dev-shm-usage" in command
    assert "--remote-debugging-port=9333" in command
    assert "--remote-debugging-address=127.0.0.1" in command


def test_playwright_backend_close_terminates_owned_chrome_process() -> None:
    process = MagicMock()
    process.poll.return_value = None
    backend = PlaywrightBackend()
    backend._runtime["chrome_process"] = process

    asyncio.run(backend.close())

    process.terminate.assert_called_once_with()
    process.wait.assert_called_once_with(timeout=5)


def test_default_chrome_executable_falls_back_to_chromium(monkeypatch) -> None:
    monkeypatch.setattr(playwright_module.os.path, "exists", lambda _path: False)
    monkeypatch.setattr(
        playwright_module.shutil,
        "which",
        lambda name: "/usr/bin/chromium" if name == "chromium" else None,
    )

    assert playwright_module._default_chrome_executable() == "/usr/bin/chromium"


def test_playwright_backend_returns_rendered_dom() -> None:
    server = _RenderServer()
    server.start()
    try:
        result = asyncio.run(
            PlaywrightBackend(mode="launch").fetch(
                CrawlRequest(
                    url=f"{server.base_url}/dynamic",
                    wait_selector="#content[data-state='ready']",
                    timeout_seconds=5,
                )
            )
        )
    finally:
        server.stop()

    assert result.success is True
    assert result.metadata is not None
    assert result.metadata.fetch_mode == FetchMode.RENDER
    assert result.metadata.status_code == 200
    assert result.body is not None
    decoded = result.body.decode("utf-8")
    assert 'data-state="ready"' in decoded
    assert "客户端渲染正文" in decoded
    assert result.metadata.links == [f"{server.base_url}/next"]


def test_playwright_backend_uses_final_main_document_response() -> None:
    server = _RenderServer()
    server.start()
    try:
        result = asyncio.run(
            PlaywrightBackend(mode="launch").fetch(
                CrawlRequest(
                    url=f"{server.base_url}/challenge",
                    wait_selector="#content[data-state='real']",
                    timeout_seconds=5,
                )
            )
        )
    finally:
        server.stop()

    assert result.success is True
    assert result.metadata is not None
    assert result.metadata.status_code == 200
    assert str(result.metadata.final_url) == f"{server.base_url}/real"
    assert result.metadata.links == [f"{server.base_url}/next"]


def test_playwright_backend_reuses_browser_after_open() -> None:
    server = _RenderServer()
    server.start()
    try:
        browser_ids, page_counts, closed_flag = asyncio.run(
            _fetch_twice_with_open(server.base_url)
        )
    finally:
        server.stop()

    assert browser_ids[0] == browser_ids[1]
    assert page_counts == [0, 0]
    assert closed_flag is True


def test_playwright_backend_closes_pages_in_shared_context() -> None:
    server = _RenderServer()
    server.start()
    try:
        page_counts = asyncio.run(_fetch_twice_with_shared_context(server.base_url))
    finally:
        server.stop()

    assert page_counts == [0, 0]


def test_playwright_backend_closes_concurrent_pages_in_shared_context() -> None:
    server = _RenderServer()
    server.start()
    try:
        in_flight_count, final_count = asyncio.run(
            _fetch_concurrently_with_shared_context(server.base_url)
        )
    finally:
        server.stop()

    assert in_flight_count == 12
    assert final_count == 0


def test_playwright_backend_closes_popup_pages_in_shared_context() -> None:
    server = _RenderServer()
    server.start()
    try:
        page_count = asyncio.run(_fetch_popup_with_shared_context(server.base_url))
    finally:
        server.stop()

    assert page_count == 0


def test_playwright_backend_closes_pages_after_timeout_in_shared_context() -> None:
    server = _RenderServer()
    server.start()
    try:
        results, page_count = asyncio.run(
            _timeout_concurrent_pages_in_shared_context(server.base_url)
        )
    finally:
        server.stop()

    assert all(result.metadata.error_type == "timeout" for result in results)
    assert page_count == 0


def test_playwright_backend_closes_pages_after_task_cancellation() -> None:
    server = _RenderServer()
    server.start()
    try:
        page_count = asyncio.run(_cancel_popup_task_in_shared_context(server.base_url))
    finally:
        server.stop()

    assert page_count == 0


def test_playwright_backend_enforces_total_render_deadline() -> None:
    server = _RenderServer()
    server.start()
    try:
        result, elapsed = asyncio.run(_fetch_with_render_deadline(server.base_url))
    finally:
        server.stop()

    assert result.success is False
    assert result.metadata is not None
    assert result.metadata.error_type == "timeout"
    assert elapsed < 1.0


async def _fetch_with_render_deadline(base_url: str):
    backend = PlaywrightBackend(mode="launch")
    await backend.open()
    try:
        started_at = time.perf_counter()
        result = await backend.render_page(
            CrawlRequest(
                url=f"{base_url}/dynamic",
                timeout_seconds=0.2,
            ),
            _slow_page_handler,
        )
        return result, time.perf_counter() - started_at
    finally:
        await backend.close()


async def _slow_page_handler(page, response, request):
    await asyncio.sleep(1.0)
    return await page.content()


async def _fetch_twice_with_open(base_url: str):
    backend = PlaywrightBackend(mode="launch")
    await backend.open()
    browser = backend._runtime["browser"]
    browser_ids: list[int] = []
    page_counts: list[int] = []

    await backend.fetch(CrawlRequest(url=f"{base_url}/dynamic", wait_selector="#content[data-state='ready']"))
    browser_ids.append(id(backend._runtime["browser"]))
    page_counts.append(sum(len(context.pages) for context in browser.contexts))
    await backend.fetch(CrawlRequest(url=f"{base_url}/dynamic", wait_selector="#content[data-state='ready']"))
    browser_ids.append(id(backend._runtime["browser"]))
    page_counts.append(sum(len(context.pages) for context in browser.contexts))

    await backend.close()
    return browser_ids, page_counts, not browser.is_connected()


async def _fetch_twice_with_shared_context(base_url: str) -> list[int]:
    backend = _SharedContextPlaywrightBackend(mode="launch")
    await backend.open()
    browser = backend._runtime["browser"]
    shared_context = await browser.new_context()
    backend._runtime["shared_context"] = shared_context
    try:
        page_counts = []
        for _ in range(2):
            await backend.fetch(
                CrawlRequest(
                    url=f"{base_url}/dynamic",
                    wait_selector="#content[data-state='ready']",
                )
            )
            page_counts.append(len(shared_context.pages))
        return page_counts
    finally:
        await backend.close()


async def _fetch_concurrently_with_shared_context(base_url: str) -> tuple[int, int]:
    backend, shared_context = await _open_shared_context_backend()
    started_count = 0
    all_started = asyncio.Event()

    async def wait_until_all_started(page, response, request):
        nonlocal started_count
        started_count += 1
        if started_count == 12:
            all_started.set()
        await asyncio.sleep(0.1)
        return await page.content()

    try:
        tasks = [
            asyncio.create_task(
                backend.render_page(
                    CrawlRequest(url=f"{base_url}/dynamic", timeout_seconds=2),
                    wait_until_all_started,
                )
            )
            for _ in range(12)
        ]
        await asyncio.wait_for(all_started.wait(), timeout=2)
        in_flight_count = len(shared_context.pages)
        await asyncio.gather(*tasks)
        return in_flight_count, len(shared_context.pages)
    finally:
        await shared_context.close()
        await backend.close()


async def _fetch_popup_with_shared_context(base_url: str) -> int:
    backend, shared_context = await _open_shared_context_backend()

    async def open_popup(page, response, request):
        await page.evaluate("window.open('/real', '_blank')")
        await asyncio.sleep(0.1)
        return await page.content()

    try:
        await backend.render_page(
            CrawlRequest(url=f"{base_url}/dynamic", timeout_seconds=2),
            open_popup,
        )
        return len(shared_context.pages)
    finally:
        await shared_context.close()
        await backend.close()


async def _timeout_concurrent_pages_in_shared_context(base_url: str):
    backend, shared_context = await _open_shared_context_backend()

    async def exceed_deadline(page, response, request):
        await asyncio.sleep(1)
        return await page.content()

    try:
        results = await asyncio.gather(
            *(
                backend.render_page(
                    CrawlRequest(url=f"{base_url}/dynamic", timeout_seconds=0.1),
                    exceed_deadline,
                )
                for _ in range(12)
            )
        )
        return results, len(shared_context.pages)
    finally:
        await shared_context.close()
        await backend.close()


async def _cancel_popup_task_in_shared_context(base_url: str) -> int:
    backend, shared_context = await _open_shared_context_backend()
    popup_opened = asyncio.Event()

    async def wait_after_popup(page, response, request):
        async with page.expect_popup() as popup_info:
            await page.evaluate("window.open('/real', '_blank')")
        await popup_info.value
        popup_opened.set()
        await asyncio.sleep(10)
        return await page.content()

    try:
        task = asyncio.create_task(
            backend.render_page(
                CrawlRequest(url=f"{base_url}/dynamic", timeout_seconds=20),
                wait_after_popup,
            )
        )
        await asyncio.wait_for(popup_opened.wait(), timeout=2)
        assert len(shared_context.pages) == 2
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return len(shared_context.pages)
    finally:
        await shared_context.close()
        await backend.close()


async def _open_shared_context_backend():
    backend = _SharedContextPlaywrightBackend(mode="launch", browser_concurrency=12)
    await backend.open()
    browser = backend._runtime["browser"]
    shared_context = await browser.new_context()
    backend._runtime["shared_context"] = shared_context
    return backend, shared_context


class _SharedContextPlaywrightBackend(PlaywrightBackend):
    async def _new_context(self, browser, headers: dict[str, str]):
        context = self._runtime["shared_context"]
        if headers:
            await context.set_extra_http_headers(headers)
        return context, False


class _RenderHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/challenge":
            body = b"""<!doctype html>
<html>
<body>
  <script>location.replace('/real');</script>
</body>
</html>"""
            self.send_response(412)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == "/real":
            body = """<!doctype html>
<html>
<body>
  <div id="content" data-state="real"><a href="/next">真实首页</a></div>
</body>
</html>""".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path == "/dynamic":
            body = """<!doctype html>
<html>
<body>
  <div id="content" data-state="pending">pending</div>
  <script>
    setTimeout(function () {
      var content = document.getElementById("content");
      content.dataset.state = "ready";
      content.innerHTML = '<a href="/next">客户端渲染正文</a>';
    }, 10);
  </script>
</body>
</html>""".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        return


class _RenderServer:
    def __init__(self) -> None:
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _RenderHandler)
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        host, port = self._server.server_address
        self.base_url = f"http://{host}:{port}"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
