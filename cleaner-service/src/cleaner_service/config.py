"""Runtime configuration for cleaner-service."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class CleanerServiceConfig:
    env: str
    # Kafka input configuration.
    kafka_bootstrap: str
    crawl_results_topic: str
    group_id: str
    # MinIO dataset configuration.
    minio_endpoint: str
    minio_bucket: str
    minio_access_key: str
    minio_secret_key: str
    minio_secure: bool
    # LLM review configuration.
    llm_base_url: str
    llm_model: str
    llm_api_key: str | None
    log_path: str | None
    health_bind_host: str = "0.0.0.0"
    health_port: int = 18084
    min_prepared_chars: int = 100
    review_sample_rate: int = 10
    priority_domains: tuple[str, ...] = ()
    output_root_prefix: str = ""

    @classmethod
    def from_env(cls) -> "CleanerServiceConfig":
        return cls(
            env=_env("WEBONE_ENV", "local"),
            kafka_bootstrap=_env("WEBONE_KAFKA_BOOTSTRAP", "localhost:9092"),
            crawl_results_topic=_env("WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results"),
            group_id=_env("WEBONE_CLEANER_SERVICE_GROUP_ID", "webone-cleaner-service"),
            minio_endpoint=_env("WEBONE_OBJECT_ENDPOINT", "localhost:9000"),
            minio_bucket=_env("WEBONE_OBJECT_BUCKET", "webone"),
            minio_access_key=_env("WEBONE_OBJECT_ACCESS_KEY", "webone"),
            minio_secret_key=_env("WEBONE_OBJECT_SECRET_KEY", ""),
            minio_secure=_env_bool("WEBONE_OBJECT_SECURE", False),
            llm_base_url=_env("WEBONE_LLM_BASE_URL", ""),
            llm_model=_env("WEBONE_LLM_MODEL", ""),
            llm_api_key=os.getenv("WEBONE_LLM_API_KEY"),
            log_path=os.getenv("WEBONE_CLEANER_SERVICE_LOG_PATH"),
            health_bind_host=_env("WEBONE_CLEANER_HEALTH_BIND_HOST", "0.0.0.0"),
            health_port=_env_int("WEBONE_CLEANER_HEALTH_PORT", 18084),
            min_prepared_chars=_env_int("WEBONE_CLEANER_MIN_PREPARED_CHARS", 100),
            review_sample_rate=_env_int("WEBONE_CLEANER_REVIEW_SAMPLE_RATE", 10),
            priority_domains=_env_tuple("WEBONE_CLEANER_PRIORITY_DOMAINS", ""),
            output_root_prefix=_env("WEBONE_CLEANER_OUTPUT_ROOT_PREFIX", ""),
        )


def _env(key: str, default: str) -> str:
    value = os.getenv(key)
    return value if value not in {None, ""} else default


def _env_bool(key: str, default: bool) -> bool:
    value = os.getenv(key)
    if value in {None, ""}:
        return default
    return value.lower() in {"1", "true", "yes", "on"}


def _env_int(key: str, default: int) -> int:
    value = os.getenv(key)
    if value in {None, ""}:
        return default
    try:
        parsed = int(value)
    except ValueError:
        return default
    return parsed if parsed > 0 else default


def _env_tuple(key: str, default: str) -> tuple[str, ...]:
    value = os.getenv(key) or default
    return tuple(item.strip().lower() for item in value.split(",") if item.strip())
