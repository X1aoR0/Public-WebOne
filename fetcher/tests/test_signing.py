from __future__ import annotations

import hmac
from hashlib import sha256
from urllib.parse import parse_qs, urlsplit

from fetcher.models import CrawlRequest
from fetcher.request.signing import HmacHeaderSigner, HmacQuerySigner, SignerRegistry, SignRule


def test_hmac_query_signer_adds_signature_query_fields() -> None:
    signer = HmacQuerySigner(secret="secret", clock=lambda: 1000, nonce_factory=lambda: "nonce-1")
    request = CrawlRequest(url="http://localhost:8080/api/signed?existing=1")

    signed = signer.sign(request)
    parsed = urlsplit(str(signed.url))
    query = parse_qs(parsed.query)

    assert query["existing"] == ["1"]
    assert query["ts"] == ["1000"]
    assert query["nonce"] == ["nonce-1"]
    assert query["sign"] == [_expected_signature("secret", "/api/signed\n1000\nnonce-1")]


def test_hmac_header_signer_adds_signature_headers() -> None:
    signer = HmacHeaderSigner(secret="secret", clock=lambda: 1000, nonce_factory=lambda: "nonce-1")
    request = CrawlRequest(
        url="http://localhost:8080/api/signed",
        headers={"User-Agent": "custom-agent"},
    )

    signed = signer.sign(request)

    assert str(signed.url) == "http://localhost:8080/api/signed"
    assert signed.headers["User-Agent"] == "custom-agent"
    assert signed.headers["X-WebOne-Ts"] == "1000"
    assert signed.headers["X-WebOne-Nonce"] == "nonce-1"
    assert signed.headers["X-WebOne-Sign"] == _expected_signature("secret", "/api/signed\n1000\nnonce-1")


def test_signer_registry_merges_default_headers_and_applies_matching_rule() -> None:
    registry = SignerRegistry(
        rules=(
            SignRule(
                host="localhost:8080",
                path_prefix="/api/",
                signer=HmacHeaderSigner(secret="secret", clock=lambda: 1000, nonce_factory=lambda: "nonce-1"),
            ),
        ),
        default_headers={"User-Agent": "WebOneBot/0.1", "Accept-Language": "zh-CN"},
    )
    request = CrawlRequest(
        url="http://localhost:8080/api/signed",
        headers={"User-Agent": "custom-agent"},
    )

    prepared = registry.prepare(request)

    assert prepared.headers["User-Agent"] == "custom-agent"
    assert prepared.headers["Accept-Language"] == "zh-CN"
    assert prepared.headers["X-WebOne-Sign"] == _expected_signature("secret", "/api/signed\n1000\nnonce-1")


def test_signer_registry_leaves_unmatched_requests_with_default_headers() -> None:
    registry = SignerRegistry(default_headers={"User-Agent": "WebOneBot/0.1"})
    request = CrawlRequest(url="http://localhost:8080/static/page/1")

    prepared = registry.prepare(request)

    assert prepared.headers == {"User-Agent": "WebOneBot/0.1"}


def _expected_signature(secret: str, payload: str) -> str:
    return hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), sha256).hexdigest()
