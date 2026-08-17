"""Zhihu CLI plugin."""

from __future__ import annotations

import json
from typing import Any

from indentity.cli_plugins.base import CapturedSession, LoginContext
from indentity.cli_plugins.default import DefaultCliPlugin

# 入库 session 的格式版本,以后如果知乎 session 结构变了，可以升级到 v2，避免旧数据和新逻辑混淆
ZHIHU_SESSION_FORMAT = "webone.session.zhihu.v1"
# 限定只保存 zhihu.com 和 zhimg.com 下的 Cookie
ZHIHU_COOKIE_DOMAIN_SUFFIXES = ("zhihu.com", "zhimg.com")
# 必须保存的Cookie
ZHIHU_REQUIRED_COOKIE_NAMES = frozenset({"z_c0"})
# 推荐保存的Cookie
ZHIHU_RECOMMENDED_COOKIE_NAMES = frozenset({"d_c0", "q_c1", "__zse_ck"})

# Zhihu插件继承自DefaultCliPlugin
class ZhihuCliPlugin(DefaultCliPlugin):
    name = "zhihu"
    site_key = "zhihu"
    # 默认登陆URL
    def default_login_url(self, _context: LoginContext) -> str:
        return "https://www.zhihu.com/signin"

    def capture_session(self, context: LoginContext) -> CapturedSession:
        # 先用默认插件抓全浏览器的Cookie
        captured = super().capture_session(context)
        payload = json.loads(captured.session_json)
        # 过滤出zhihu的Cookie
        cookies = _zhihu_cookies(payload.get("cookies", []))
        origins = payload.get("origins", [])
        if not isinstance(origins, list):
            origins = []
        # 重新组装格式
        payload = {
            "format": ZHIHU_SESSION_FORMAT,
            "cookies": cookies,
            "origins": origins,
            "validation": {
                "required_cookie_names": sorted(ZHIHU_REQUIRED_COOKIE_NAMES),
                "recommended_cookie_names": sorted(ZHIHU_RECOMMENDED_COOKIE_NAMES),
            },
        }
        return CapturedSession(
            session_json=json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n"
        )

    # 检查Cookie
    def validate_session(self, context: LoginContext, session: CapturedSession) -> None:
        payload = json.loads(session.session_json)
        cookies = payload.get("cookies")
        if not isinstance(cookies, list):
            raise ValueError("zhihu session cookies must be a list")
        names = _cookie_names(cookies)
        missing = ZHIHU_REQUIRED_COOKIE_NAMES - names
        if missing:
            raise ValueError(f"zhihu session missing required cookies: {', '.join(sorted(missing))}")


def _zhihu_cookies(cookies: Any) -> list[dict[str, Any]]:
    if not isinstance(cookies, list):
        return []
    filtered = []
    for cookie in cookies:
        if not isinstance(cookie, dict):
            continue
        if _is_zhihu_cookie(cookie):
            filtered.append(cookie)
    return filtered


def _is_zhihu_cookie(cookie: dict[str, Any]) -> bool:
    domain = str(cookie.get("domain") or cookie.get("host") or "").lstrip(".").lower()
    if not domain:
        return str(cookie.get("name") or "") in ZHIHU_REQUIRED_COOKIE_NAMES
    return any(domain == suffix or domain.endswith(f".{suffix}") for suffix in ZHIHU_COOKIE_DOMAIN_SUFFIXES)

def _cookie_names(cookies: list[Any]) -> set[str]:
    return {str(cookie.get("name")) for cookie in cookies if isinstance(cookie, dict) and cookie.get("name")}
