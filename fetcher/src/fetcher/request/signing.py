"""Request signing hooks for Fetcher backends."""

from __future__ import annotations

import hashlib
import hmac
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

from fetcher.models import CrawlRequest
from fetcher.request.profiles import DEFAULT_BROWSER_HEADERS

Clock = Callable[[], int]
NonceFactory = Callable[[], str]


class RequestSigner:
    """Transform a CrawlRequest before a backend sends it."""

    def sign(self, request: CrawlRequest) -> CrawlRequest:
        return request


@dataclass(frozen=True)
class HmacQuerySigner(RequestSigner):
    """Add HMAC signature fields to the request query string."""

    secret: str
    clock: Clock = lambda: int(time.time())
    nonce_factory: NonceFactory = lambda: uuid4().hex

    def sign(self, request: CrawlRequest) -> CrawlRequest:
        parsed = urlsplit(str(request.url))
        ts = str(self.clock())
        nonce = self.nonce_factory()
        sign = _hmac_sha256_hex(self.secret, _mock_site_payload(parsed.path, ts, nonce))

        query = parse_qsl(parsed.query, keep_blank_values=True)
        query.extend([("ts", ts), ("nonce", nonce), ("sign", sign)])
        signed_url = urlunsplit(
            (
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                urlencode(query),
                parsed.fragment,
            )
        )
        return request.model_copy(update={"url": signed_url})


@dataclass(frozen=True)
class HmacHeaderSigner(RequestSigner):
    """Add HMAC signature fields to request headers."""

    secret: str
    timestamp_header: str = "X-WebOne-Ts"
    nonce_header: str = "X-WebOne-Nonce"
    signature_header: str = "X-WebOne-Sign"
    clock: Clock = lambda: int(time.time())
    nonce_factory: NonceFactory = lambda: uuid4().hex

    def sign(self, request: CrawlRequest) -> CrawlRequest:
        parsed = urlsplit(str(request.url))
        ts = str(self.clock())
        nonce = self.nonce_factory()
        sign = _hmac_sha256_hex(self.secret, _mock_site_payload(parsed.path, ts, nonce))
        headers = {
            **request.headers,
            self.timestamp_header: ts,
            self.nonce_header: nonce,
            self.signature_header: sign,
        }
        return request.model_copy(update={"headers": headers})


@dataclass(frozen=True)
class SignRule:
    """A host/path scoped signer registration."""

    host: str
    path_prefix: str
    signer: RequestSigner

    def matches(self, request: CrawlRequest) -> bool:
        parsed = urlsplit(str(request.url))
        return parsed.netloc == self.host and parsed.path.startswith(self.path_prefix)


@dataclass(frozen=True)
class SignerRegistry:
    """Apply default headers and the first matching signer rule."""

    rules: tuple[SignRule, ...] = ()
    default_headers: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_BROWSER_HEADERS))

    def prepare(self, request: CrawlRequest) -> CrawlRequest:
        prepared = request.model_copy(update={"headers": {**self.default_headers, **request.headers}})
        for rule in self.rules:
            if rule.matches(prepared):
                return rule.signer.sign(prepared)
        return prepared


def _mock_site_payload(path: str, ts: str, nonce: str) -> str:
    return path + "\n" + ts + "\n" + nonce


def _hmac_sha256_hex(secret: str, payload: str) -> str:
    mac = hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256)
    return mac.hexdigest()
