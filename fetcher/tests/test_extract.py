from __future__ import annotations

from fetcher.extract import extract_links, normalize_link


def test_extract_links_from_mock_static_page() -> None:
    html = """
    <!doctype html>
    <html>
      <head>
        <link rel="stylesheet" href="/assets/site.css">
        <link rel="canonical" href="/static/page/1">
      </head>
      <body>
        <article data-page-id="1">
          <a href="/static/page/1">本文固定链接</a>
          <a href="/static/page/2">下一篇静态文章</a>
          <a href="/dynamic/page/1">相关动态页面</a>
          <a href="/login">登录入口</a>
          <a href="/media/image/1.jpg">文章配图</a>
        </article>
      </body>
    </html>
    """

    links = extract_links(html, "http://localhost:8080/static/page/1")

    assert links == [
        "http://localhost:8080/static/page/1",
        "http://localhost:8080/static/page/2",
        "http://localhost:8080/dynamic/page/1",
        "http://localhost:8080/login",
    ]


def test_extract_links_filters_static_resources() -> None:
    html = """
    <link rel="stylesheet" href="/assets/site.css">
    <link rel="canonical" href="/static/page/1">
    <img src="/media/image/1.jpg">
    <script src="/assets/dynamic.js"></script>
    <a href="/download/report.pdf">report</a>
    <a href="/static/page/2">page</a>
    """

    links = extract_links(html, "http://localhost:8080/static/page/1")

    assert links == [
        "http://localhost:8080/static/page/1",
        "http://localhost:8080/static/page/2",
    ]


def test_extract_links_filters_and_deduplicates() -> None:
    html = """
    <a href="/static/page/2#comments">with fragment</a>
    <a href="/static/page/2">duplicate</a>
    <a href="#local">local fragment</a>
    <a href="javascript:void(0)">js</a>
    <a href="mailto:test@example.com">mail</a>
    <a href="tel:10086">tel</a>
    <a href="data:text/plain,hello">data</a>
    """

    links = extract_links(html, "http://localhost:8080/static/page/1")

    assert links == ["http://localhost:8080/static/page/2"]


def test_normalize_link_handles_absolute_relative_and_invalid_links() -> None:
    base_url = "http://localhost:8080/static/page/1"

    assert normalize_link("/dynamic/page/1", base_url) == "http://localhost:8080/dynamic/page/1"
    assert normalize_link("https://example.com/a#x", base_url) == "https://example.com/a"
    assert normalize_link("  /login  ", base_url) == "http://localhost:8080/login"
    assert normalize_link("", base_url) is None
    assert normalize_link("#section", base_url) is None
    assert normalize_link("mailto:test@example.com", base_url) is None
