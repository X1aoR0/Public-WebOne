"""LLM extraction and review abstractions for cleaner-service."""

from __future__ import annotations

from typing import Protocol

from cleaner_service.review_schema import PROMPT_VERSION
from cleaner_service.models import LlmPreparedInput, LlmReview


class ReviewClient(Protocol):
    def review(self, prepared_input: LlmPreparedInput) -> LlmReview:
        """Extract training text and review one document."""


class StubReviewClient:
    """Deterministic local review client used by the initial skeleton and tests."""

    model = "stub-reviewer"

    def review(self, prepared_input: LlmPreparedInput) -> LlmReview:
        prepared_text = prepared_input.prepared_text.strip()
        decision = "accept" if len(prepared_text) >= 200 else "reject"
        score = 80 if decision == "accept" else 35
        training_text = prepared_text if decision == "accept" else None
        return LlmReview(
            url=prepared_input.url,
            url_hash=prepared_input.url_hash,
            final_url=prepared_input.final_url,
            domain=prepared_input.domain,
            title_hint=prepared_input.title_hint,
            prepared_text=prepared_input.prepared_text,
            body_sha256=prepared_input.body_sha256,
            body_path=prepared_input.body_path,
            fetched_at=prepared_input.fetched_at,
            prompt_version=PROMPT_VERSION,
            model=self.model,
            decision=decision,
            page_type="content_page" if decision == "accept" else "junk_page",
            score=score,
            confidence=0.5,
            training_text=training_text,
            reason="stub accepted visible text" if decision == "accept" else "stub low-quality page",
        )
