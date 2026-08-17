from __future__ import annotations

import json
import urllib.error
import urllib.request

from policy_controller.health import start_liveness_server


def _get(url: str) -> tuple[int, dict]:
    with urllib.request.urlopen(url, timeout=5) as response:  # noqa: S310 - localhost test.
        return response.status, json.loads(response.read().decode("utf-8"))


def test_liveness_health_returns_ok() -> None:
    server = start_liveness_server("127.0.0.1", 0, service_name="policy-controller")
    try:
        port = server.server_address[1]
        status, payload = _get(f"http://127.0.0.1:{port}/health")
        assert status == 200
        assert payload == {"status": "ok", "service": "policy-controller"}
    finally:
        server.shutdown()


def test_liveness_unknown_path_returns_404() -> None:
    server = start_liveness_server("127.0.0.1", 0, service_name="policy-controller")
    try:
        port = server.server_address[1]
        try:
            _get(f"http://127.0.0.1:{port}/other")
            raised = False
        except urllib.error.HTTPError as exc:
            raised = exc.code == 404
        assert raised
    finally:
        server.shutdown()
