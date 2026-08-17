from __future__ import annotations

import json

import pytest

from indentity.cli_plugins import CapturedSession, LoginContext, get_cli_plugin
from indentity.cli_plugins.default import DefaultCliPlugin
from indentity.cli_plugins.zhihu import ZhihuCliPlugin
from indentity.models import UpstreamProxyPayload


def test_get_cli_plugin_returns_builtin_plugins() -> None:
    assert get_cli_plugin("default").name == "default"
    assert get_cli_plugin(" ZHIHU ").name == "zhihu"


def test_get_cli_plugin_rejects_unknown_plugin() -> None:
    with pytest.raises(ValueError, match="unknown identity CLI plugin"):
        get_cli_plugin("unknown")


def test_default_plugin_captures_cookie_session(tmp_path, monkeypatch) -> None:
    context = _context(tmp_path)

    def fake_run(command, *, check, cwd):
        assert check is True
        assert command[:2] == ["node", "indentity/tools/capture_firefox_session.mjs"]
        assert command[2] == context.bidi_ws_url
        assert cwd is not None
        (tmp_path / "session.json").write_text('{"cookies":[],"origins":[]}\n', encoding="utf-8")

    monkeypatch.setattr("indentity.cli_plugins.default.subprocess.run", fake_run)

    session = DefaultCliPlugin().capture_session(context)

    assert session.session_json == '{"cookies":[],"origins":[]}\n'


def test_zhihu_plugin_wraps_and_validates_session(tmp_path, monkeypatch) -> None:
    context = _context(tmp_path)
    monkeypatch.setattr(
        DefaultCliPlugin,
        "capture_session",
        lambda _self, _context: CapturedSession(
            session_json=json.dumps(
                {
                    "cookies": [
                        {"name": "z_c0", "value": "token", "domain": ".zhihu.com"},
                        {"name": "d_c0", "value": "device", "domain": ".zhihu.com"},
                        {"name": "ignored", "value": "x", "domain": "example.com"},
                    ],
                    "origins": [],
                }
            )
        ),
    )
    session = ZhihuCliPlugin().capture_session(context)
    payload = json.loads(session.session_json)

    assert payload["format"] == "webone.session.zhihu.v1"
    assert [cookie["name"] for cookie in payload["cookies"]] == ["z_c0", "d_c0"]
    assert payload["validation"] == {
        "recommended_cookie_names": ["__zse_ck", "d_c0", "q_c1"],
        "required_cookie_names": ["z_c0"],
    }
    ZhihuCliPlugin().validate_session(context, session)


def test_zhihu_plugin_requires_z_c0(tmp_path) -> None:
    with pytest.raises(ValueError, match="z_c0"):
        ZhihuCliPlugin().validate_session(
            _context(tmp_path),
            CapturedSession(session_json='{"cookies":[],"origins":[]}'),
        )


def _context(tmp_path) -> LoginContext:
    return LoginContext(
        identity_id="zhihu-001",
        site_key="zhihu",
        account_id="account-001",
        credential_json='{"username":"demo"}',
        upstream_proxy=UpstreamProxyPayload(
            name="proxy-a",
            type="trojan",
            server="proxy.example.com",
            port=443,
        ),
        fingerprint_json_path=tmp_path / "fingerprint.json",
        work_dir=tmp_path,
        firefox_profile_dir=tmp_path / "profile",
        bidi_ws_url="ws://127.0.0.1:1234/session",
    )
