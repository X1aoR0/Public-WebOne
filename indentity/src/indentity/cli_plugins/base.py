"""CLI plugin protocol for site-specific identity session capture."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from indentity.models import UpstreamProxyPayload


@dataclass(frozen=True)
class LoginContext:
    identity_id: str
    site_key: str
    account_id: str
    credential_json: str
    upstream_proxy: UpstreamProxyPayload
    fingerprint_json_path: Path
    work_dir: Path
    firefox_profile_dir: Path
    bidi_ws_url: str


@dataclass(frozen=True)
class CapturedSession:
    session_json: str


class IdentityCliPlugin(Protocol):
    name: str
    site_key: str

    def default_login_url(self, context: LoginContext) -> str:
        """Return the default login URL for this site."""

    def before_login(self, context: LoginContext) -> None:
        """Run before Firefox is launched."""

    def capture_session(self, context: LoginContext) -> CapturedSession:
        """Capture site-specific session material while Firefox is alive."""

    def validate_session(self, context: LoginContext, session: CapturedSession) -> None:
        """Validate captured session material before it is submitted."""
