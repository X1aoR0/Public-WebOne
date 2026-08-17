from __future__ import annotations

import json

from frontier.url import normalize_url, url_hash


def test_normalize_removes_tracking_query_and_fragment() -> None:
    result = normalize_url("https://Example.COM/article?id=1&utm_source=x#comment")

    assert not result.rejected
    assert result.normalized_url == "https://example.com/article?id=1"
    assert result.url_hash == url_hash("https://example.com/article?id=1")
    assert result.removed_query_params == ["utm_source"]


def test_normalize_sorts_query_and_removes_default_http_port() -> None:
    result = normalize_url("http://example.com:80/a?b=2&a=1")

    assert result.normalized_url == "http://example.com/a?a=1&b=2"


def test_normalize_adds_root_path_and_removes_default_https_port() -> None:
    result = normalize_url("https://example.com:443")

    assert result.normalized_url == "https://example.com/"


def test_normalize_rejects_unsupported_scheme() -> None:
    result = normalize_url("mailto:test@example.com")

    assert result.rejected
    assert result.normalized_url is None
    assert result.url_hash is None
    assert result.reject_reason == "unsupported_scheme"


def test_normalize_rejects_missing_host() -> None:
    result = normalize_url("https:///missing-host")

    assert result.rejected
    assert result.reject_reason == "missing_host"


def test_normalize_result_is_json_serializable() -> None:
    result = normalize_url("https://example.com/path?id=1")

    encoded = json.dumps(result.to_dict(), sort_keys=True)

    assert '"normalized_url": "https://example.com/path?id=1"' in encoded


def test_chinese_path_is_preserved_as_percent_encoded_url() -> None:
    result = normalize_url("https://example.com/文章/一?utm_medium=x&q=测试")

    assert result.normalized_url == "https://example.com/%E6%96%87%E7%AB%A0/%E4%B8%80?q=%E6%B5%8B%E8%AF%95"


def test_normalize_preserves_encoded_reserved_path_characters() -> None:
    encoded_slash = normalize_url("https://example.com/a%2Fb")
    literal_slash = normalize_url("https://example.com/a/b")

    assert encoded_slash.normalized_url == "https://example.com/a%2Fb"
    assert literal_slash.normalized_url == "https://example.com/a/b"
    assert encoded_slash.url_hash != literal_slash.url_hash


def test_normalize_decodes_unreserved_path_characters() -> None:
    result = normalize_url("https://example.com/%7Euser/%41")

    assert result.normalized_url == "https://example.com/~user/A"
