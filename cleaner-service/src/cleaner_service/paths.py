"""Deterministic MinIO dataset path planning."""

from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256

from cleaner_service.models import CrawlResultRef, DatasetPaths


def partition_from_result(result: CrawlResultRef) -> tuple[str, str]:
    timestamp = result.fetched_at or datetime.now(timezone.utc)
    timestamp = timestamp.astimezone(timezone.utc)
    return timestamp.strftime("%Y-%m-%d"), timestamp.strftime("%H")


def object_key(prefix: str, dataset: str, date: str, hour: str, url_hash: str) -> str:
    root = prefix.strip("/")
    dataset_path = f"{dataset}/date={date}/hour={hour}/{safe_url_hash(url_hash)}.json"
    return f"{root}/{dataset_path}" if root else dataset_path


def dataset_paths(prefix: str, result: CrawlResultRef) -> DatasetPaths:
    date, hour = partition_from_result(result)
    url_hash = result.url_hash or hash_url(result.url)
    return DatasetPaths(
        llm_review=object_key(prefix, "silver/llm_review", date, hour, url_hash),
    )


def hash_url(url: str) -> str:
    return sha256(url.encode("utf-8")).hexdigest()


def safe_url_hash(value: str) -> str:
    stripped = value.strip()
    if not stripped:
        return "missing-url-hash"
    return "".join(ch if ch.isalnum() or ch in {"-", "_", "."} else "_" for ch in stripped)[:128]
