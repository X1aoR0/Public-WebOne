"""Minimal HTTP server for browser identity usage."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from pydantic import ValidationError

from indentity.models import (
    AcquireIdentityRequest,
    AddIdentityRequest,
    AddProxiesRequest,
    ReleaseProxyRequest,
    ReleaseIdentityRequest,
    ReserveProxyRequest,
    SetProxyAvailabilityRequest,
)
from indentity.service import (
    IdentityService,
    IdentityOwnershipError,
    IdentityUnavailableError,
    ProxyReservationError,
    ProxyUnavailableError,
)


def make_handler(service: IdentityService, *, api_token: str = ""):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - stdlib API.
            if not self._authorized():
                return
            if self.path == "/v1/add_proxies":
                try:
                    request = AddProxiesRequest(**self._read_json())
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                result = service.add_proxy_nodes(request)
                self._json(201, result.model_dump(mode="json"))
                return
            if self.path == "/v1/add_identity":
                try:
                    request = AddIdentityRequest(**self._read_json())
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                try:
                    identity = service.add_identity(request)
                except ProxyReservationError as exc:
                    self._json(409, {"error": "proxy_reservation_invalid", "message": str(exc)})
                    return
                self._json(201, identity.model_dump(mode="json"))
                return
            if self.path == "/v1/reserve_proxy":
                try:
                    request = ReserveProxyRequest(**self._read_json())
                    reservation = service.reserve_proxy(request.identity_id)
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                except ProxyUnavailableError as exc:
                    self._json(409, {"error": "proxy_unavailable", "message": str(exc)})
                    return
                self._json(200, reservation.model_dump(mode="json"))
                return
            if self.path == "/v1/release_proxy":
                try:
                    request = ReleaseProxyRequest(**self._read_json())
                    service.release_proxy(
                        proxy_id=request.proxy_id,
                        identity_id=request.identity_id,
                    )
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                except ProxyReservationError as exc:
                    self._json(409, {"error": "proxy_reservation_invalid", "message": str(exc)})
                    return
                self._json(200, {"released": True})
                return
            if self.path == "/v1/set_proxy_availability":
                try:
                    request = SetProxyAvailabilityRequest(**self._read_json())
                    service.set_proxy_availability(
                        proxy_id=request.proxy_id,
                        available=request.available,
                    )
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                except ProxyReservationError as exc:
                    self._json(409, {"error": "proxy_state_invalid", "message": str(exc)})
                    return
                self._json(200, {"updated": True})
                return
            if self.path in {"/v1/acquire_identity", "/v1/acquire_lease"}:
                try:
                    request = AcquireIdentityRequest(**self._read_json())
                    bundle = service.acquire_browser_identity(
                        site_key=request.site_key,
                        owner_instance_id=request.owner_instance_id,
                    )
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                except IdentityUnavailableError as exc:
                    self._json(409, {"error": "identity_unavailable", "message": str(exc)})
                    return
                self._json(200, bundle.model_dump(mode="json"))
                return
            if self.path == "/v1/release_identity":
                try:
                    request = ReleaseIdentityRequest(**self._read_json())
                    service.release_browser_identity(
                        identity_id=request.identity_id,
                        owner_instance_id=request.owner_instance_id,
                    )
                except (ValidationError, ValueError, KeyError) as exc:
                    self._json(400, {"error": "invalid_request", "message": str(exc)})
                    return
                except IdentityOwnershipError as exc:
                    self._json(409, {"error": "identity_not_owned", "message": str(exc)})
                    return
                self._json(200, {"released": True})
                return
            if self.path != "/v1/acquire_lease":
                self._json(404, {"error": "not_found"})
                return

        def do_GET(self) -> None:  # noqa: N802 - stdlib API.
            # /health 是无鉴权 liveness 端点,供 Dashboard 主动探测,不暴露任何身份数据。
            if self.path.split("?", 1)[0] == "/health":
                self._json(200, {"status": "ok", "service": "identity"})
                return
            if not self._authorized():
                return
            identity_prefix = "/v1/identities/"
            if self.path.startswith(identity_prefix):
                path = self.path.removeprefix(identity_prefix).split("?", 1)[0]
                parts = path.split("/")
                if len(parts) != 2 or parts[1] not in {"status", "bundle"}:
                    self._json(404, {"error": "not_found"})
                    return
                identity_id = parts[0]
                owner_instance_id = self._query_param("owner_instance_id")
                if not owner_instance_id:
                    self._json(400, {"error": "invalid_request", "message": "owner_instance_id is required"})
                    return
                if parts[1] == "status":
                    self._json(
                        200,
                        service.get_identity_status(
                            identity_id=identity_id,
                            owner_instance_id=owner_instance_id,
                        ),
                    )
                    return
                try:
                    bundle = service.get_browser_identity(
                        identity_id=identity_id,
                        owner_instance_id=owner_instance_id,
                    )
                except IdentityOwnershipError as exc:
                    self._json(409, {"error": "identity_not_owned", "message": str(exc)})
                    return
                self._json(200, bundle.model_dump(mode="json"))
                return
            prefix = "/v1/leases/"
            if not self.path.startswith(prefix):
                self._json(404, {"error": "not_found"})
                return
            lease_id = self.path.removeprefix(prefix).split("?", 1)[0]
            self._json(200, service.get_lease_status(lease_id))

        def log_message(self, _format: str, *_args: object) -> None:
            return

        def _authorized(self) -> bool:
            if not api_token:
                return True
            expected = f"Bearer {api_token}"
            if self.headers.get("authorization", "") == expected:
                return True
            self._json(401, {"error": "unauthorized"})
            return False

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("content-length", "0"))
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def _query_param(self, name: str) -> str | None:
            if "?" not in self.path:
                return None
            query = self.path.split("?", 1)[1]
            for item in query.split("&"):
                key, _, value = item.partition("=")
                if key == name:
                    return value
            return None

        def _json(self, status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return Handler


def serve(service: IdentityService, host: str, port: int, *, api_token: str = "") -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), make_handler(service, api_token=api_token))
    server.serve_forever()
    return server
