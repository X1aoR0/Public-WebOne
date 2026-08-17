"""Kafka worker loop for cleaner-service."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from confluent_kafka import Consumer

from cleaner_service.config import CleanerServiceConfig
from cleaner_service.llm_client import LLMReviewClient
from cleaner_service.minio_body import MinIOBodyReader
from cleaner_service.minio_writer import MinIOJsonWriter
from cleaner_service.review_schema import PROMPT_VERSION
from cleaner_service.models import CrawlResultRef, LlmPreparedInput, LlmReview
from cleaner_service.paths import dataset_paths, hash_url
from cleaner_service.prepare import prepare_llm_input
from cleaner_service.review import ReviewClient


class CleanerProcessStatus(StrEnum):
    PROCESSED = "processed"
    NO_MESSAGE = "no_message"
    SKIPPED = "skipped"
    INVALID_MESSAGE = "invalid_message"
    FAILED = "failed"


@dataclass(frozen=True)
class CleanerProcessResult:
    status: CleanerProcessStatus
    url: str | None = None
    output_path: str | None = None
    written_uri: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class CleanerServiceWorker:
    def __init__(
        self,
        config: CleanerServiceConfig,
        *,
        consumer: Consumer | None = None,
        body_reader: MinIOBodyReader | None = None,
        writer: MinIOJsonWriter | None = None,
        reviewer: ReviewClient | None = None,
    ) -> None:
        self.config = config
        self.consumer = consumer or Consumer(
            {
                "bootstrap.servers": config.kafka_bootstrap,
                "group.id": config.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "client.id": config.group_id,
            }
        )
        self.body_reader = body_reader or MinIOBodyReader(config)
        self.writer = writer or MinIOJsonWriter(config)
        if reviewer is not None:
            self.reviewer = reviewer
        else:
            if not config.llm_api_key:
                raise ValueError("WEBONE_LLM_API_KEY must be set for cleaner-service worker")
            self.reviewer = LLMReviewClient(
                api_key=config.llm_api_key,
                base_url=config.llm_base_url,
                model=config.llm_model,
            )
        self._subscribed = False

    def process_once(self, timeout_seconds: float = 1.0) -> CleanerProcessResult:
        if not self._subscribed:
            self.consumer.subscribe([self.config.crawl_results_topic])
            self._subscribed = True

        message = self.consumer.poll(timeout_seconds)
        if message is None:
            return CleanerProcessResult(status=CleanerProcessStatus.NO_MESSAGE)
        if message.error():
            return CleanerProcessResult(status=CleanerProcessStatus.FAILED, error=str(message.error()))

        try:
            payload = json.loads(message.value().decode("utf-8"))
            result = CrawlResultRef.from_payload(payload.get("crawl_result", payload))
            sample_rate = self.sample_rate_for(result)
            if not self.should_review(result, sample_rate):
                self._commit(message)
                return CleanerProcessResult(status=CleanerProcessStatus.SKIPPED, url=result.url, error="sample skipped")
            if result.status_code != 200:
                review = local_reject_review(
                    result,
                    "blocked_or_error",
                    "non-200 status",
                    sample_rate=sample_rate,
                )
                paths = dataset_paths(self.config.output_root_prefix, result)
                written_uri = self.writer.write_llm_review(paths.llm_review, review)
                self._commit(message)
                return CleanerProcessResult(
                    status=CleanerProcessStatus.PROCESSED,
                    url=result.url,
                    output_path=paths.llm_review,
                    written_uri=written_uri,
                    error="local reject: non-200 status",
                )
            if not result.body_path:
                review = local_reject_review(
                    result,
                    "blocked_or_error",
                    "missing body_path",
                    sample_rate=sample_rate,
                )
                paths = dataset_paths(self.config.output_root_prefix, result)
                written_uri = self.writer.write_llm_review(paths.llm_review, review)
                self._commit(message)
                return CleanerProcessResult(
                    status=CleanerProcessStatus.PROCESSED,
                    url=result.url,
                    output_path=paths.llm_review,
                    written_uri=written_uri,
                    error="local reject: missing body_path",
                )

            body = self.body_reader.read_body(result.body_path)
            prepared = prepare_llm_input(result, body)
            paths = dataset_paths(self.config.output_root_prefix, result)
            if len(prepared.prepared_text) < self.config.min_prepared_chars:
                review = local_reject_review(
                    result,
                    "junk_page",
                    "prepared text shorter than minimum",
                    prepared,
                    sample_rate=sample_rate,
                )
                written_uri = self.writer.write_llm_review(paths.llm_review, review)
                self._commit(message)
                return CleanerProcessResult(
                    status=CleanerProcessStatus.PROCESSED,
                    url=result.url,
                    output_path=paths.llm_review,
                    written_uri=written_uri,
                    error="local reject: short prepared text",
                )

            review = self.reviewer.review(prepared)
            review.sample_rate = sample_rate
            written_uri = self.writer.write_llm_review(paths.llm_review, review)
            self._commit(message)
            return CleanerProcessResult(
                status=CleanerProcessStatus.PROCESSED,
                url=result.url,
                output_path=paths.llm_review,
                written_uri=written_uri,
            )
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
            return CleanerProcessResult(status=CleanerProcessStatus.INVALID_MESSAGE, error=str(exc))
        except Exception as exc:
            return CleanerProcessResult(status=CleanerProcessStatus.FAILED, error=str(exc))

    def close(self) -> None:
        self.consumer.close()

    def _commit(self, message) -> None:
        self.consumer.commit(message=message, asynchronous=False)

    def sample_rate_for(self, result: CrawlResultRef) -> int:
        domain = (result.domain or "").lower()
        if domain in self.config.priority_domains:
            return 1
        return self.config.review_sample_rate

    @staticmethod
    def should_review(result: CrawlResultRef, sample_rate: int) -> bool:
        if sample_rate <= 1:
            return True
        url_hash = result.url_hash or hash_url(result.url)
        try:
            sample_value = int(url_hash[:16], 16)
        except ValueError:
            sample_value = int(hash_url(result.url)[:16], 16)
        return sample_value % sample_rate == 0


def local_reject_review(
        result: CrawlResultRef,
        page_type: str,
        reason: str,
        prepared: LlmPreparedInput | None = None,
        *,
        sample_rate: int = 1,
) -> LlmReview:
    prepared_text = prepared.prepared_text if prepared is not None else ""
    title_hint = prepared.title_hint if prepared is not None else ""
    url_hash = result.url_hash or hash_url(result.url)
    return LlmReview(
        url=result.url,
        url_hash=url_hash,
        final_url=result.final_url,
        domain=result.domain,
        title_hint=title_hint,
        prepared_text=prepared_text,
        body_sha256=result.body_sha256,
        body_path=result.body_path,
        fetched_at=result.fetched_at,
        prompt_version=PROMPT_VERSION,
        model="local-filter",
        decision="reject",
        page_type=page_type,
        score=0,
        confidence=1.0,
        training_text=None,
        reason=reason,
        sample_rate=sample_rate,
        reviewed_at=datetime.now(timezone.utc),
    )
