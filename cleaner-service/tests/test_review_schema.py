from datetime import datetime, timezone

from cleaner_service.review_schema import (
    DECISIONS,
    PAGE_TYPES,
    PROMPT_VERSION,
    SYSTEM_PROMPT,
    build_user_payload,
    validate_review_payload,
)
from cleaner_service.models import LlmPreparedInput


def _valid_payload() -> dict:
    return {
        "decision": "reject",
        "page_type": "sso_or_login",
        "score": 10,
        "confidence": 0.95,
        "training_text": None,
        "reason": "login page",
    }


def test_schema_constants_are_explicit() -> None:
    assert "accept" in DECISIONS
    assert "content_page" in PAGE_TYPES
    assert "sso_or_login" in PAGE_TYPES
    assert PROMPT_VERSION == "cleaner-llm-strict-corpus-v2"
    assert "summary" not in SYSTEM_PROMPT
    assert "training_text must be null" in SYSTEM_PROMPT
    assert "Never accept below 80" in SYSTEM_PROMPT
    assert "knowledge-base" in SYSTEM_PROMPT
    assert "listings" in SYSTEM_PROMPT
    assert "synthetic fixtures" in SYSTEM_PROMPT
    assert "编者按" in SYSTEM_PROMPT
    assert "Do not summarize" in SYSTEM_PROMPT
    assert "Extraction-over-rejection rule" in SYSTEM_PROMPT
    assert "merely because the prepared text also contains extensive menus" in SYSTEM_PROMPT


def test_build_user_payload_uses_prepared_text() -> None:
    prepared = LlmPreparedInput(
        url="https://example.com/a",
        url_hash="hash",
        domain="example.com",
        title_hint="Title",
        prepared_text="URL: https://example.com/a\nVISIBLE_TEXT:\nBody",
        fetched_at=datetime(2026, 8, 14, 3, 4, 5, tzinfo=timezone.utc),
    )

    payload = build_user_payload(prepared)

    assert payload["task_version"] == PROMPT_VERSION
    assert payload["document"]["url"] == "https://example.com/a"
    assert payload["document"]["prepared_text"].endswith("Body")


def test_validate_review_payload_accepts_reject_without_training_text() -> None:
    assert validate_review_payload(_valid_payload()) == []


def test_validate_review_payload_rejects_bad_enums() -> None:
    payload = _valid_payload()
    payload["decision"] = "maybe"
    payload["page_type"] = "bad"
    payload["score"] = 101
    payload["reason"] = ""

    errors = validate_review_payload(payload)

    assert "decision must be one of accept, reject" in errors
    assert "page_type is not allowed" in errors
    assert "score must be an integer in [0, 100]" in errors
    assert "reason must be a non-empty string" in errors


def test_validate_review_payload_rejects_training_text_for_reject_decision() -> None:
    payload = _valid_payload()
    payload["training_text"] = "should be null"

    errors = validate_review_payload(payload)

    assert "training_text must be null when decision is reject" in errors


def test_validate_review_payload_accepts_strict_content_page() -> None:
    payload = {
        "decision": "accept",
        "page_type": "content_page",
        "score": 86,
        "confidence": 0.9,
        "training_text": "Title\n\nA complete standalone document.",
        "reason": "single complete article",
    }

    assert validate_review_payload(payload) == []


def test_validate_review_payload_rejects_low_score_accept() -> None:
    payload = {
        "decision": "accept",
        "page_type": "content_page",
        "score": 70,
        "confidence": 0.9,
        "training_text": "Some text",
        "reason": "useful text",
    }

    assert "accept decision requires score in [80, 100]" in validate_review_payload(payload)


def test_validate_review_payload_rejects_inconsistent_page_types_and_scores() -> None:
    accepted_listing = {
        "decision": "accept",
        "page_type": "junk_page",
        "score": 85,
        "confidence": 0.9,
        "training_text": "A card listing",
        "reason": "many snippets",
    }
    rejected_content = {
        "decision": "reject",
        "page_type": "content_page",
        "score": 80,
        "confidence": 0.9,
        "training_text": None,
        "reason": "listing page",
    }

    accepted_errors = validate_review_payload(accepted_listing)
    rejected_errors = validate_review_payload(rejected_content)

    assert "accept decision requires page_type content_page" in accepted_errors
    assert "reject decision cannot use page_type content_page" in rejected_errors
    assert "reject decision requires score in [0, 79]" in rejected_errors
