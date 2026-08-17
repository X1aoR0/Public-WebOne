"""Default CLI plugin that captures Firefox cookies via BiDi."""

from __future__ import annotations

import subprocess
from pathlib import Path

from indentity.cli_plugins.base import CapturedSession, LoginContext


class DefaultCliPlugin:
    name = "default"
    site_key = "*"

    def default_login_url(self, _context: LoginContext) -> str:
        return "about:blank"

    def before_login(self, _context: LoginContext) -> None:
        return None

    # 默认实现，通过Bidi 从Firefox里抓Cookie
    def capture_session(self, context: LoginContext) -> CapturedSession:
        session_path = context.work_dir / "session.json"
        subprocess.run(
            [
                "node",
                "indentity/tools/capture_firefox_session.mjs",
                context.bidi_ws_url,
                str(session_path),
            ],
            check=True,
            cwd=Path.cwd(),
        )
        return CapturedSession(session_json=session_path.read_text(encoding="utf-8"))

    def validate_session(self, _context: LoginContext, _session: CapturedSession) -> None:
        return None
