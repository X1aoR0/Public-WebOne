"""Thin identity-service client used by fetcher browser-instance startup."""

from __future__ import annotations

from dataclasses import dataclass
import os
from typing import Any

import requests


@dataclass(frozen=True)
class IdentityBundle:
    """Fetcher-facing subset of an IdentityBundle."""

    identity_id: str
    site_key: str
    owner_instance_id: str | None
    updated_at: str | None
    upstream_proxy: dict[str, Any]
    fingerprint_profile_json: str
    session_json: str


class IdentityClient:
    """HTTP client for acquiring browser identities."""

    def __init__(self, base_url: str, timeout: float = 5.0, api_token: str | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.api_token = api_token if api_token is not None else os.getenv("WEBONE_IDENTITY_API_TOKEN", "")

    def acquire(self, *, site_key: str, instance_id: str) -> IdentityBundle:
        response = requests.post(
            f"{self.base_url}/v1/acquire_identity",
            json={
                "site_key": site_key,
                "owner_instance_id": instance_id,
            },
            headers=self._headers(),
            timeout=self.timeout,
        )
        response.raise_for_status()
        return bundle_from_payload(response.json())

    def release(self, *, identity_id: str, instance_id: str) -> None:
        response = requests.post(
            f"{self.base_url}/v1/release_identity",
            json={
                "identity_id": identity_id,
                "owner_instance_id": instance_id,
            },
            headers=self._headers(),
            timeout=self.timeout,
        )
        response.raise_for_status()

    def status(self, *, identity_id: str, instance_id: str) -> str:
        response = requests.get(
            f"{self.base_url}/v1/identities/{identity_id}/status",
            params={"owner_instance_id": instance_id},
            headers=self._headers(),
            timeout=self.timeout,
        )
        response.raise_for_status()
        return str(response.json()["state"])

    def get(self, *, identity_id: str, instance_id: str) -> IdentityBundle:
        response = requests.get(
            f"{self.base_url}/v1/identities/{identity_id}/bundle",
            params={"owner_instance_id": instance_id},
            headers=self._headers(),
            timeout=self.timeout,
        )
        response.raise_for_status()
        return bundle_from_payload(response.json())

    def _headers(self) -> dict[str, str]:
        if not self.api_token:
            return {}
        return {"authorization": f"Bearer {self.api_token}"}


def bundle_from_payload(payload: dict[str, Any]) -> IdentityBundle:
    return IdentityBundle(
        identity_id=payload["identity_id"],
        site_key=payload["site_key"],
        owner_instance_id=payload.get("owner_instance_id"),
        updated_at=payload.get("updated_at"),
        upstream_proxy=payload["upstream_proxy"],
        fingerprint_profile_json=payload["fingerprint_profile_json"],
        session_json=payload["session_json"],
    )
