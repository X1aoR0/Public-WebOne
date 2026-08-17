"""OpenAI-compatible reviewer implementation."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import requests

from cleaner_service.review_schema import PROMPT_VERSION, SYSTEM_PROMPT, build_user_payload, validate_review_payload
from cleaner_service.models import LlmPreparedInput, LlmReview


class LLMReviewClient:
    def __init__(
        self,
        *,
        api_key: str,
        base_url: str,
        model: str,
        timeout_seconds: float = 90.0,
    ) -> None:
        if not api_key:
            raise ValueError("OpenAI-compatible api_key must be non-empty")
        if not base_url:
            raise ValueError("OpenAI-compatible base_url must be non-empty")
        if not model:
            raise ValueError("OpenAI-compatible model must be non-empty")
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout_seconds = timeout_seconds

    def review(self, prepared_input: LlmPreparedInput) -> LlmReview:
        response = requests.post(
            f"{self.base_url}/chat/completions",
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            json={
                "model": self.model,
                "thinking": {"type": "disabled"},
                "temperature": 0,
                "response_format": {"type": "json_object"},
                "messages": [
                    {"role": "system", "content": SYSTEM_PROMPT},
                    {
                        "role": "user",
                        "content": json.dumps(build_user_payload(prepared_input), ensure_ascii=False),
                    },
                ],
            },
            timeout=self.timeout_seconds,
        )
        if response.status_code < 200 or response.status_code >= 300:
            raise RuntimeError(f"llm status {response.status_code}: {response.text}")

        content = response.json()["choices"][0]["message"]["content"]
        payload = json.loads(content)
        errors = validate_review_payload(payload)
        if errors:
            raise ValueError("invalid llm review payload: " + "; ".join(errors))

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
            decision=payload["decision"],
            page_type=payload["page_type"],
            score=int(payload["score"]),
            confidence=float(payload["confidence"]),
            training_text=payload.get("training_text"),
            reason=payload["reason"],
            reviewed_at=datetime.now(timezone.utc),
        )
