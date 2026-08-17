from __future__ import annotations

import json

from fetcher.structured_log import emit_event


def test_emit_event_writes_jsonl(monkeypatch, tmp_path) -> None:
    log_path = tmp_path / "fetcher.jsonl"
    monkeypatch.setenv("WEBONE_FETCHER_LOG_PATH", str(log_path))

    emit_event(
        "fetch_succeeded",
        trace_id="task-1",
        url_hash="hash-1",
        domain="example.com",
        status_code=200,
        attrs={"backend": "fake"},
    )

    payload = json.loads(log_path.read_text(encoding="utf-8"))
    assert payload["service"] == "fetcher"
    assert payload["event"] == "fetch_succeeded"
    assert payload["trace_id"] == "task-1"
    assert payload["url_hash"] == "hash-1"
    assert payload["domain"] == "example.com"
    assert payload["status_code"] == 200
    assert payload["attrs"] == {"backend": "fake"}


def test_emit_event_can_be_disabled(monkeypatch, tmp_path) -> None:
    log_path = tmp_path / "fetcher.jsonl"
    monkeypatch.setenv("WEBONE_FETCHER_LOG_PATH", str(log_path))
    monkeypatch.setenv("WEBONE_FETCHER_LOG_DISABLED", "1")

    emit_event("fetch_started")

    assert not log_path.exists()
