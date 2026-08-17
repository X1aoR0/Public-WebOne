"""Playwright-based render backend for JavaScript-heavy pages."""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from hashlib import sha256
from typing import TYPE_CHECKING, Any

from fetcher.extract import extract_links
from fetcher.models import CrawlRequest, CrawlResult, FetchErrorType, FetchMode, RawDocumentMetadata

if TYPE_CHECKING:
    from playwright.async_api import Page, Response

PageHandler = Callable[["Page", "Response | None", CrawlRequest], Awaitable[bytes | str | None]]


@dataclass(frozen=True)
class PlaywrightBackend:
    """使用 Playwright 执行浏览器渲染抓取。"""

    name: str = "playwright"
    mode: str = os.getenv("WEBONE_PLAYWRIGHT_MODE", "chrome_cdp")
    headless: bool = True
    browser_channel: str | None = os.getenv("WEBONE_PLAYWRIGHT_CHANNEL", "chrome") or None
    executable_path: str | None = os.getenv("WEBONE_PLAYWRIGHT_EXECUTABLE_PATH") or None
    cdp_endpoint: str = os.getenv("WEBONE_CHROME_CDP_ENDPOINT", "http://127.0.0.1:9333")
    cdp_port: int = int(os.getenv("WEBONE_CHROME_CDP_PORT", "9333"))
    cdp_user_data_dir: str = os.getenv("WEBONE_CHROME_CDP_PROFILE", "/tmp/webone-chrome-cdp-profile")
    browser_concurrency: int = 2
    block_resource_types: tuple[str, ...] = ("image", "media", "font")
    _runtime: dict[str, Any] = field(default_factory=dict, init=False, compare=False, repr=False)

    async def open(self) -> None:
        """启动或连接可复用的浏览器，供一批 render 任务共享。"""

        from playwright.async_api import async_playwright

        await self.close()
        playwright = await async_playwright().start()
        try:
            if self.mode == "chrome_cdp":
                browser = await self._connect_or_launch_cdp(playwright)
            elif self.mode == "launch":
                browser = await self._launch_browser(playwright)
            else:
                raise ValueError(f"unsupported PlaywrightBackend mode: {self.mode}")
        except Exception:
            await playwright.stop()
            raise
        self._runtime["playwright"] = playwright
        self._runtime["browser"] = browser
        self._runtime["semaphore"] = asyncio.Semaphore(self.browser_concurrency)

    async def close(self) -> None:
        """关闭 open() 创建的浏览器资源。"""

        browser = self._runtime.pop("browser", None)
        playwright = self._runtime.pop("playwright", None)
        chrome_process = self._runtime.pop("chrome_process", None)
        self._runtime.pop("semaphore", None)
        try:
            if browser is not None:
                await browser.close()
        finally:
            try:
                if playwright is not None:
                    await playwright.stop()
            finally:
                if chrome_process is not None and chrome_process.poll() is None:
                    chrome_process.terminate()
                    try:
                        chrome_process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        chrome_process.kill()
                        chrome_process.wait()

    async def _launch_browser(self, playwright):
        """用 Playwright 托管方式启动浏览器。"""

        launch_options: dict[str, object] = {"headless": self.headless}
        if self.executable_path:
            launch_options["executable_path"] = self.executable_path
        elif self.browser_channel:
            launch_options["channel"] = self.browser_channel
        return await playwright.chromium.launch(**launch_options)

    async def _connect_or_launch_cdp(self, playwright):
        """默认模式：连接本地 Chrome CDP；连不上则启动本地 Chrome 后再连接。"""

        try:
            return await playwright.chromium.connect_over_cdp(self.cdp_endpoint)
        except Exception:
            process = self._launch_local_chrome_for_cdp()
            try:
                browser = await self._wait_for_cdp(playwright)
            except Exception:
                process.terminate()
                raise
            self._runtime["chrome_process"] = process
            return browser

    def _launch_local_chrome_for_cdp(self) -> subprocess.Popen:
        """启动一个普通本地 Chrome，并暴露 remote-debugging-port。"""

        executable = self.executable_path or _default_chrome_executable()
        os.makedirs(self.cdp_user_data_dir, exist_ok=True)
        command = [
            executable,
            f"--remote-debugging-port={self.cdp_port}",
            "--remote-debugging-address=127.0.0.1",
            f"--user-data-dir={self.cdp_user_data_dir}",
            "--no-first-run",
            "--no-default-browser-check",
        ]
        if self.headless:
            command.append("--headless=new")
        if os.name == "posix" and os.geteuid() == 0:
            command.append("--no-sandbox")
        if os.name == "posix":
            command.append("--disable-dev-shm-usage")
        return subprocess.Popen(
            command,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    async def _wait_for_cdp(self, playwright):
        last_error: Exception | None = None
        for _ in range(30):
            try:
                return await playwright.chromium.connect_over_cdp(self.cdp_endpoint)
            except Exception as exc:  # noqa: BLE001 - retry until Chrome exposes CDP.
                last_error = exc
                await asyncio.sleep(0.2)
        assert last_error is not None
        raise last_error

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        """打开页面、等待 JS 执行，并返回渲染后的 DOM。"""

        return await self.render_page(request)

    async def render_page(self, request: CrawlRequest, page_handler: PageHandler | None = None) -> CrawlResult:
        """渲染一个页面；page_handler 用于站点插件写死额外等待/点击/滚动逻辑。"""

        from playwright.async_api import TimeoutError as PlaywrightTimeoutError

        started_at = time.perf_counter()
        opened_here = "browser" not in self._runtime
        try:
            if opened_here:
                await self.open()
            semaphore = self._runtime["semaphore"]
            # 浏览器冷启动和并发排队不占用单页面 deadline。
            async with semaphore:
                async with asyncio.timeout(request.timeout_seconds):
                    return await self._render_with_browser(request, started_at, page_handler)
        except (PlaywrightTimeoutError, TimeoutError) as exc:
            return _error_result(request, started_at, FetchErrorType.TIMEOUT, str(exc))
        except Exception as exc:  # noqa: BLE001 - backend boundary converts framework errors.
            return _error_result(request, started_at, FetchErrorType.NETWORK_ERROR, str(exc))
        finally:
            if opened_here:
                await self.close()

    async def _render_with_browser(
        self,
        request: CrawlRequest,
        started_at: float,
        page_handler: PageHandler | None,
    ) -> CrawlResult:
        """在已启动 browser 上完成一次页面渲染。"""

        timeout_ms = int(request.timeout_seconds * 1000)
        browser = self._runtime["browser"]
        context, context_owned = await self._new_context(browser, request.headers)
        task_pages: list[Page] = []
        task_page_ids: set[int] = set()

        def remember_task_page(task_page: "Page") -> None:
            """记录主页面及其 popup，批次共享 context 时只清理当前任务创建的页面。"""

            page_id = id(task_page)
            if page_id in task_page_ids:
                return
            task_page_ids.add(page_id)
            task_pages.append(task_page)
            task_page.on("popup", remember_task_page)

        try:
            page = await context.new_page()
            remember_task_page(page)
            page.set_default_timeout(timeout_ms)
            page.set_default_navigation_timeout(timeout_ms)
            document_responses: dict[str, Response] = {}

            def remember_main_document_response(response: "Response") -> None:
                if response.request.resource_type == "document":
                    document_responses[response.url] = response

            page.on("response", remember_main_document_response)
            await self._install_resource_blocker(page)

            # 打开页面
            response = await page.goto(str(request.url), wait_until="domcontentloaded", timeout=timeout_ms)
            if response is not None:
                remember_main_document_response(response)
            # 这里外包给plugin做处理
            body = await self._render_body(page, response, request, page_handler)
            final_url = page.url
            final_response = document_responses.get(final_url, response)
            status_code = final_response.status if final_response is not None else None
            content_type = final_response.headers.get("content-type", "") if final_response is not None else ""
            elapsed_ms = round((time.perf_counter() - started_at) * 1000)
            error_type = _classify_status_code(status_code)
            links = extract_links(body.decode("utf-8", errors="replace"), final_url)
            metadata = RawDocumentMetadata(
                url=str(request.url),
                final_url=final_url,
                fetch_mode=FetchMode.RENDER,
                status_code=status_code,
                content_type=content_type,
                elapsed_ms=elapsed_ms,
                body_sha256=sha256(body).hexdigest(),
                body_bytes=len(body),
                links=links,
                error_type=error_type,
            )
            return CrawlResult(
                request=request,
                metadata=metadata,
                body=body if error_type is None else None,
                success=error_type is None,
                error_message=None if error_type is None else f"HTTP {status_code}",
            )
        finally:
            try:
                await self._close_task_pages(task_pages)
            finally:
                if context_owned:
                    await context.close()

    async def _new_context(self, browser, headers: dict[str, str]):
        if self.mode == "chrome_cdp" and browser.contexts:
            context = browser.contexts[0]
            if headers:
                await context.set_extra_http_headers(headers)
            return context, False
        return await browser.new_context(extra_http_headers=headers), True

    async def _close_task_pages(self, task_pages: list["Page"]) -> None:
        """逆序关闭任务页面；popup 先于 opener 关闭，避免残留在共享 context。"""

        close_errors: list[Exception] = []
        for task_page in reversed(task_pages):
            if task_page.is_closed():
                continue
            try:
                await task_page.close(run_before_unload=False)
            except Exception as exc:  # noqa: BLE001 - continue closing sibling popup pages.
                close_errors.append(exc)
        if close_errors:
            raise close_errors[0]

    async def _render_body(
        self,
        page: "Page",
        response: "Response | None",
        request: CrawlRequest,
        page_handler: PageHandler | None,
    ) -> bytes:
        """执行默认等待或站点插件自定义逻辑，并返回最终 HTML。"""

        timeout_ms = int(request.timeout_seconds * 1000)
        # 先走page handler
        if page_handler is not None:
            custom_body = await page_handler(page, response, request)
            if isinstance(custom_body, bytes):
                return custom_body
            if isinstance(custom_body, str):
                return custom_body.encode("utf-8")
        # 回退到两种默认行为
        elif request.wait_selector:
            await page.wait_for_selector(request.wait_selector, timeout=timeout_ms)
        else:
            await page.wait_for_load_state("networkidle", timeout=timeout_ms)
        return (await page.content()).encode("utf-8")

    # 屏蔽静态资源
    async def _install_resource_blocker(self, page: "Page") -> None:
        """屏蔽高成本静态资源；站点插件需要时可以构造不同 backend 实例。"""

        if not self.block_resource_types:
            return

        async def route_handler(route) -> None:
            if route.request.resource_type in self.block_resource_types:
                await route.abort()
                return
            await route.continue_()

        # 页面加载后，每一个请求都会经过一个route_handler
        await page.route("**/*", route_handler)


def _error_result(
    request: CrawlRequest,
    started_at: float,
    error_type: FetchErrorType,
    message: str,
) -> CrawlResult:
    elapsed_ms = round((time.perf_counter() - started_at) * 1000)
    return CrawlResult(
        request=request,
        metadata=RawDocumentMetadata(
            url=str(request.url),
            final_url=str(request.url),
            fetch_mode=FetchMode.RENDER,
            elapsed_ms=elapsed_ms,
            error_type=error_type,
        ),
        success=False,
        error_message=message,
    )


def _classify_status_code(status_code: int | None) -> FetchErrorType | None:
    if status_code is None:
        return FetchErrorType.UNKNOWN
    if 200 <= status_code < 400:
        return None
    if status_code == 404:
        return FetchErrorType.NOT_FOUND
    if status_code == 403:
        return FetchErrorType.FORBIDDEN
    if status_code == 429:
        return FetchErrorType.RATE_LIMITED
    if status_code >= 500:
        return FetchErrorType.SERVER_ERROR
    return FetchErrorType.UNKNOWN


def _default_chrome_executable() -> str:
    macos_path = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if os.path.exists(macos_path):
        return macos_path
    for executable in ("google-chrome", "chromium", "chromium-browser"):
        path = shutil.which(executable)
        if path:
            return path
    return "google-chrome"
