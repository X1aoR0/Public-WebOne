import json
from datetime import datetime, timezone

import cleaner_service.llm_client as llm_client_module
from cleaner_service.llm_client import LLMReviewClient
from cleaner_service.models import LlmPreparedInput


class _Response:
    status_code = 200
    text = "ok"

    def json(self):
        return {
            "choices": [
                {
                    "message": {
                        "content": json.dumps(
                            {
                                "decision": "accept",
                                "page_type": "content_page",
                                "score": 88,
                                "confidence": 0.9,
                                "training_text": "clean text",
                                "reason": "useful content",
                            }
                        )
                    }
                }
            ]
        }

    def raise_for_status(self):
        return None


def test_llm_review_client_builds_request_and_maps_response(monkeypatch) -> None:
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append({"url": url, "headers": headers, "json": json, "timeout": timeout})
        return _Response()

    monkeypatch.setattr(llm_client_module.requests, "post", fake_post)
    prepared = LlmPreparedInput(
        url="https://example.com/a",
        url_hash="hash",
        domain="example.com",
        title_hint="Title",
        prepared_text="VISIBLE_TEXT:\nBody",
        fetched_at=datetime(2026, 8, 14, 3, 4, 5, tzinfo=timezone.utc),
    )

    review = LLMReviewClient(
        api_key="secret",
        base_url="https://llm.example.com",
        model="review-model",
    ).review(prepared)

    assert review.url == "https://example.com/a"
    assert review.url_hash == "hash"
    assert review.decision == "accept"
    assert review.page_type == "content_page"
    assert review.score == 88
    assert review.training_text == "clean text"
    assert calls[0]["url"] == "https://llm.example.com/chat/completions"
    assert calls[0]["headers"]["Authorization"] == "Bearer secret"
    assert calls[0]["json"]["model"] == "review-model"
    assert calls[0]["json"]["thinking"] == {"type": "disabled"}
    assert calls[0]["json"]["temperature"] == 0
    assert calls[0]["json"]["response_format"] == {"type": "json_object"}


def test_llm_review_client_rejects_invalid_payload(monkeypatch) -> None:
    class BadResponse(_Response):
        def json(self):
            return {"choices": [{"message": {"content": json.dumps({"decision": "bad"})}}]}

    def fake_post(url, headers, json, timeout):
        return BadResponse()

    monkeypatch.setattr(llm_client_module.requests, "post", fake_post)
    prepared = LlmPreparedInput(url="https://example.com/a", url_hash="hash", prepared_text="Body")

    try:
        LLMReviewClient(
            api_key="secret",
            base_url="https://llm.example.com",
            model="review-model",
        ).review(prepared)
    except ValueError as exc:
        assert "invalid llm review payload" in str(exc)
    else:
        raise AssertionError("expected invalid payload error")


def test_llm_review_client_requires_endpoint_and_model() -> None:
    try:
        LLMReviewClient(api_key="secret", base_url="", model="review-model")
    except ValueError as exc:
        assert "base_url" in str(exc)
    else:
        raise AssertionError("expected base_url validation error")

    try:
        LLMReviewClient(api_key="secret", base_url="https://llm.example.com", model="")
    except ValueError as exc:
        assert "model" in str(exc)
    else:
        raise AssertionError("expected model validation error")
