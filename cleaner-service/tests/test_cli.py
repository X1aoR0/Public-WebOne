import json
from urllib.request import urlopen
from pathlib import Path

from cleaner_service.cli import main
from cleaner_service.config import CleanerServiceConfig
from cleaner_service.health import start_health_server


def test_health_reports_configuration(monkeypatch, capsys) -> None:
    monkeypatch.setenv("WEBONE_ENV", "test")
    monkeypatch.setenv("WEBONE_OBJECT_BUCKET", "bucket")
    monkeypatch.setenv("WEBONE_LLM_API_KEY", "secret")

    code = main(["health"])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "ok"
    assert payload["env"] == "test"
    assert payload["bucket"] == "bucket"
    assert payload["llm_configured"] is True
    assert payload["health_port"] == 18084


def test_process_one_json_outputs_planned_records(tmp_path: Path, capsys) -> None:
    crawl_result = tmp_path / "crawl.json"
    body = tmp_path / "body.html"
    crawl_result.write_text(json.dumps({
        "url": "https://example.com/a",
        "metadata": {
            "url_hash": "hash",
            "domain": "example.com",
            "fetched_at": "2026-08-14T03:04:05Z",
        },
    }))
    body.write_text("<html><head><title>T</title></head><body><h1>H</h1><p>Useful body.</p></body></html>")

    code = main(["process-one-json", "--crawl-result-json", str(crawl_result), "--body-file", str(body)])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["url"] == "https://example.com/a"
    assert payload["llm_review"]["title_hint"] == "T"
    assert "Useful body." in payload["llm_review"]["prepared_text"]
    assert payload["llm_review"]["model"] == "stub-reviewer"
    assert payload["llm_review"]["training_text"] is None
    assert payload["llm_review"]["decision"] == "reject"
    assert payload["llm_review"]["page_type"] == "junk_page"
    assert payload["llm_review"]["reason"] == "stub low-quality page"
    assert payload["llm_review"]["url_hash"] == "hash"
    assert payload["paths"]["llm_review"] == "silver/llm_review/date=2026-08-14/hour=03/hash.json"


def test_http_health_endpoint_reports_state() -> None:
    config = CleanerServiceConfig(
        env="test",
        kafka_bootstrap="kafka",
        crawl_results_topic="crawl_results",
        group_id="cleaner-group",
        minio_endpoint="localhost:9000",
        minio_bucket="webone",
        minio_access_key="access",
        minio_secret_key="secret",
        minio_secure=False,
        llm_base_url="https://llm.example.com",
        llm_model="llm-chat",
        llm_api_key="secret",
        log_path=None,
        health_bind_host="127.0.0.1",
        health_port=0,
    )
    server, _, state = start_health_server(config)
    try:
        state.update({"status": "no_message", "iteration": 3})
        port = server.server_address[1]
        with urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as response:
            payload = json.loads(response.read().decode("utf-8"))
    finally:
        server.shutdown()
        server.server_close()

    assert payload["status"] == "ok"
    assert payload["service"] == "cleaner-service"
    assert payload["llm_configured"] is True
    assert payload["last_result"]["iteration"] == 3
