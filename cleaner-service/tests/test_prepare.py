from cleaner_service.models import CrawlResultRef
from cleaner_service.prepare import normalize_text, prepare_llm_input, is_hidden


def test_prepare_llm_input_keeps_visible_text_and_drops_script() -> None:
    result = CrawlResultRef(url="https://example.com/a", url_hash="hash", body_sha256="body")
    html = b"""
    <html>
      <head><title>Example Title</title><script>alert(1)</script></head>
      <body>
        <h1>Main Heading</h1>
        <p>First paragraph with useful text.</p>
        <li>List item text.</li>
      </body>
    </html>
    """

    prepared = prepare_llm_input(result, html)

    assert prepared.url == "https://example.com/a"
    assert prepared.url_hash == "hash"
    assert prepared.title_hint == "Example Title"
    assert "URL: https://example.com/a" in prepared.prepared_text
    assert "DOMAIN:" in prepared.prepared_text
    assert "TITLE: Example Title" in prepared.prepared_text
    assert "Main Heading" in prepared.prepared_text
    assert "First paragraph with useful text." in prepared.prepared_text
    assert "alert(1)" not in prepared.prepared_text


def test_normalize_text_and_hidden_detection() -> None:
    assert normalize_text(" a\n  b\tc ") == "a b c"
    assert is_hidden({"hidden": ""})
    assert is_hidden({"aria-hidden": "true"})
    assert is_hidden({"style": "display: none"})
    assert not is_hidden({"style": "color: red"})
