from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

import fetcher.cli as cli
from fetcher.cli import main
from fetcher.kafka_worker import WorkerBatchResult, WorkerBatchStatus
from fetcher.models import CrawlRequest, CrawlResult, FetchMode, RawDocumentMetadata


def test_main_prints_help_when_no_command(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main([])
    # pytest 内置 fixture，用来捕获 stdout / stderr
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "Fetch web pages for the WebOne crawl pipeline." in captured.out
    assert "crawl" in captured.out


def test_crawl_command_fetches_and_writes_raw_storage(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backend = _FakeBackend()

    monkeypatch.setattr(cli, "register_builtin_backends", lambda: None)
    monkeypatch.setattr(cli, "get_backend", lambda name: backend)

    exit_code = main(
        [
            "crawl",
            "--backend",
            "fake",
            "--url",
            "http://localhost:8080/static/page/1",
            "--out",
            str(tmp_path),
        ]
    )

    captured = capsys.readouterr()

    assert exit_code == 0
    assert "backend=fake" in captured.out
    assert "success=true" in captured.out
    assert "status_code=200" in captured.out
    assert "metadata_path=" in captured.out
    assert "body_path=" in captured.out
    assert backend.seen_request is not None
    assert str(backend.seen_request.url) == "http://localhost:8080/static/page/1"
    assert list(tmp_path.glob("crawl/date=*/hour=*/html/*.html"))
    assert list(tmp_path.glob("crawl/date=*/hour=*/meta/*.metadata.json"))


def test_crawl_command_reports_unknown_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "register_builtin_backends", lambda: None)
    monkeypatch.setattr(
        cli,
        "get_backend",
        lambda name: (_ for _ in ()).throw(ValueError("unknown backend 'missing'")),
    )

    with pytest.raises(SystemExit) as exc_info:
        main(
            [
                "crawl",
                "--backend",
                "missing",
                "--url",
                "http://localhost:8080/static/page/1",
            ]
        )

    assert exc_info.value.code == 2


def test_worker_batch_command_passes_concurrency_args(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_worker = _FakeWorker()
    monkeypatch.setattr(cli, "new_worker", lambda args, parser: fake_worker)

    exit_code = main(
        [
            "worker-batch",
            "--batch-size",
            "7",
            "--concurrency",
            "3",
            "--timeout-seconds",
            "0.25",
        ]
    )

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 0
    assert fake_worker.batch_kwargs == {
        "batch_size": 7,
        "concurrency": 3,
        "timeout_seconds": 0.25,
    }
    assert fake_worker.closed is True
    assert payload["status"] == "processed"
    assert payload["claimed_count"] == 7


def test_worker_loop_reuses_batch_until_max_iterations(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_worker = _FakeWorker(
        [
            WorkerBatchResult(
                status=WorkerBatchStatus.PROCESSED,
                requested_count=5,
                claimed_count=5,
                processed_count=5,
                failed_count=0,
                results=[],
            ),
            WorkerBatchResult(
                status=WorkerBatchStatus.NO_MESSAGE,
                requested_count=5,
                claimed_count=0,
                processed_count=0,
                failed_count=0,
                results=[],
            ),
        ]
    )
    monkeypatch.setattr(cli, "new_worker", lambda args, parser: fake_worker)
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)

    exit_code = main(
        [
            "worker-loop",
            "--batch-size",
            "5",
            "--concurrency",
            "2",
            "--timeout-seconds",
            "0.25",
            "--idle-sleep-seconds",
            "0.1",
            "--max-iterations",
            "2",
        ]
    )

    captured = capsys.readouterr()
    lines = [json.loads(line) for line in captured.out.splitlines()]
    assert exit_code == 0
    assert fake_worker.batch_calls == [
        {"batch_size": 5, "concurrency": 2, "timeout_seconds": 0.25},
        {"batch_size": 5, "concurrency": 2, "timeout_seconds": 0.25},
    ]
    assert fake_worker.closed is True
    assert [line["iteration"] for line in lines] == [1, 2]
    assert [line["status"] for line in lines] == ["processed", "no_message"]


def test_worker_loop_exits_on_failed_batch(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_worker = _FakeWorker(
        [
            WorkerBatchResult(
                status=WorkerBatchStatus.FAILED,
                requested_count=5,
                claimed_count=1,
                processed_count=0,
                failed_count=1,
                results=[],
            )
        ]
    )
    monkeypatch.setattr(cli, "new_worker", lambda args, parser: fake_worker)

    exit_code = main(["worker-loop", "--max-iterations", "10"])

    captured = capsys.readouterr()
    payload = json.loads(captured.out)
    assert exit_code == 1
    assert len(fake_worker.batch_calls) == 1
    assert fake_worker.closed is True
    assert payload["status"] == "failed"
    assert payload["iteration"] == 1


def test_worker_loop_continues_after_partial_failed_batch(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_worker = _FakeWorker(
        [
            WorkerBatchResult(
                status=WorkerBatchStatus.PARTIAL_FAILED,
                requested_count=5,
                claimed_count=5,
                processed_count=3,
                failed_count=2,
                results=[],
            ),
            WorkerBatchResult(
                status=WorkerBatchStatus.NO_MESSAGE,
                requested_count=5,
                claimed_count=0,
                processed_count=0,
                failed_count=0,
                results=[],
            ),
        ]
    )
    monkeypatch.setattr(cli, "new_worker", lambda args, parser: fake_worker)
    monkeypatch.setattr(cli.time, "sleep", lambda seconds: None)

    exit_code = main(["worker-loop", "--max-iterations", "2"])

    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert exit_code == 0
    assert [line["status"] for line in lines] == ["partial_failed", "no_message"]
    assert len(fake_worker.batch_calls) == 2
    assert fake_worker.closed is True


def test_worker_args_default_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBONE_FETCHER_BACKEND", "aiohttp")
    monkeypatch.setenv("WEBONE_KAFKA_BOOTSTRAP", "redpanda:9092")
    monkeypatch.setenv("WEBONE_FETCH_TASKS_TOPIC", "fetch_tasks_local")
    monkeypatch.setenv("WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results_local")
    monkeypatch.setenv("WEBONE_FETCHER_GROUP_ID", "fetcher-group")
    monkeypatch.setenv("WEBONE_FETCHER_CLIENT_ID", "fetcher-client")
    monkeypatch.setenv("WEBONE_FETCHER_TIMEOUT_SECONDS", "0.75")
    monkeypatch.setenv("WEBONE_FETCH_TIMEOUT_SECONDS", "9.5")
    monkeypatch.setenv("WEBONE_PLAYWRIGHT_CONCURRENCY", "12")
    monkeypatch.setenv("WEBONE_CRAWL_PLUGIN_CONFIG", "fetcher-plugins.json")
    parser = cli.build_parser()

    args = parser.parse_args(["worker-once"])

    assert args.backend == "aiohttp"
    assert args.kafka_bootstrap == "redpanda:9092"
    assert args.fetch_tasks_topic == "fetch_tasks_local"
    assert args.crawl_results_topic == "crawl_results_local"
    assert args.group_id == "fetcher-group"
    assert args.client_id == "fetcher-client"
    assert args.timeout_seconds == 0.75
    assert args.fetch_timeout_seconds == 9.5
    assert args.playwright_concurrency == 12
    assert args.crawl_plugin_config == "fetcher-plugins.json"


def test_build_minio_raw_storage_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBONE_STORAGE_BACKEND", "minio")
    monkeypatch.setenv("WEBONE_OBJECT_ENDPOINT", "minio:9000")
    monkeypatch.setenv("WEBONE_OBJECT_ACCESS_KEY", "access")
    monkeypatch.setenv("WEBONE_OBJECT_SECRET_KEY", "secret")
    monkeypatch.setenv("WEBONE_OBJECT_BUCKET", "bucket-a")
    monkeypatch.setenv("WEBONE_OBJECT_ROOT_PREFIX", "raw-prod")
    monkeypatch.setenv("WEBONE_OBJECT_SECURE", "true")
    parser = cli.build_parser()
    args = parser.parse_args(["worker-once"])

    storage = cli.build_raw_storage(args)

    assert storage.config.endpoint == "minio:9000"
    assert storage.config.access_key == "access"
    assert storage.config.secret_key == "secret"
    assert storage.config.bucket == "bucket-a"
    assert storage.config.root_prefix == "raw-prod"
    assert storage.config.secure is True


def test_build_minio_storage_requires_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WEBONE_STORAGE_BACKEND", "minio")
    monkeypatch.setenv("WEBONE_OBJECT_ENDPOINT", "minio:9000")
    monkeypatch.setenv("WEBONE_OBJECT_ACCESS_KEY", "access")
    monkeypatch.delenv("WEBONE_OBJECT_SECRET_KEY", raising=False)
    monkeypatch.delenv("WEBONE_MINIO_SECRET_KEY", raising=False)
    parser = cli.build_parser()
    args = parser.parse_args(["worker-once"])

    with pytest.raises(ValueError, match="minio storage requires"):
        cli.build_raw_storage(args)


class _FakeBackend:
    name = "fake"

    def __init__(self) -> None:
        self.seen_request: CrawlRequest | None = None

    async def fetch(self, request: CrawlRequest) -> CrawlResult:
        self.seen_request = request
        metadata = RawDocumentMetadata(
            url=request.url,
            final_url=request.url,
            fetch_mode=FetchMode.HTTP,
            status_code=200,
            content_type="text/html; charset=utf-8",
            elapsed_ms=5,
        )
        return CrawlResult(
            request=request,
            metadata=metadata,
            body=b"<!doctype html><title>ok</title>",
            success=True,
        )


class _FakeWorker:
    def __init__(self, batch_results: list[WorkerBatchResult] | None = None) -> None:
        self.batch_kwargs: dict[str, Any] | None = None
        self.batch_calls: list[dict[str, Any]] = []
        self.batch_results = list(batch_results or [])
        self.closed = False

    def process_batch(self, **kwargs) -> WorkerBatchResult:
        self.batch_kwargs = kwargs
        self.batch_calls.append(kwargs)
        if self.batch_results:
            return self.batch_results.pop(0)
        return WorkerBatchResult(
            status=WorkerBatchStatus.PROCESSED,
            requested_count=kwargs["batch_size"],
            claimed_count=kwargs["batch_size"],
            processed_count=kwargs["batch_size"],
            failed_count=0,
            results=[],
        )

    def close(self) -> None:
        self.closed = True
