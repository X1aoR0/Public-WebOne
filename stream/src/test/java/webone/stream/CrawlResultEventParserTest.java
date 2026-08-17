package webone.stream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class CrawlResultEventParserTest {
    @Test
    void parsesCurrentFetcherPayloadAndDerivesDomain() {
        CrawlResultEvent event = CrawlResultEventParser.parse("""
                {
                  "url_hash": "abc123",
                  "task_id": "task-1",
                  "status_code": 200,
                  "error_type": null,
                  "final_url": "https://Example.COM/a",
                  "body_path": "data/raw/example.html",
                  "metadata_path": "data/raw/example.metadata.json",
                  "body_sha256": "body-hash",
                  "body_bytes": 48213,
                  "elapsed_ms": 312,
                  "links": ["https://example.com/next", "https://example.com/about"],
                  "fetched_at": "2026-08-02T03:01:57Z"
                }
                """);

        assertEquals("abc123", event.getUrlHash());
        assertEquals("https://Example.COM/a", event.getFinalUrl());
        assertEquals("example.com", event.getDomain());
        assertEquals(312, event.getElapsedMs());
        assertEquals(48213, event.getBodySize());
        assertEquals("data/raw/example.html", event.getBodyPath());
        assertEquals(2, event.getDiscoveredLinksCount());
        assertEquals(1785639717000L, event.getFetchedAt());
    }

    @Test
    void fallsBackToOriginalUrlWhenFinalUrlIsBlank() {
        CrawlResultEvent event = CrawlResultEventParser.parse("""
                {
                  "url_hash": "abc123",
                  "url": "https://Example.COM/original",
                  "status_code": 200,
                  "error_type": null,
                  "final_url": "",
                  "body_path": "data/raw/example.html",
                  "body_sha256": "body-hash",
                  "body_bytes": 48213,
                  "elapsed_ms": 312,
                  "links": [],
                  "fetched_at": "2026-08-02T03:01:57Z"
                }
                """);

        assertEquals("https://Example.COM/original", event.getFinalUrl());
        assertEquals("example.com", event.getDomain());
        assertEquals(200, event.getStatusCode());
    }

    @Test
    void rejectsEventWithoutDomainOrValidUrl() {
        assertThrows(
                CrawlResultEventParser.InvalidCrawlResultEventException.class,
                () -> CrawlResultEventParser.parse("""
                        {
                          "url_hash": "abc123",
                          "status_code": 200,
                          "final_url": "not-a-url"
                        }
                        """)
        );
    }

    @Test
    void rejectsEventMissingCurrentFetcherRequiredFields() {
        assertThrows(
                CrawlResultEventParser.InvalidCrawlResultEventException.class,
                () -> CrawlResultEventParser.parse("""
                        {
                          "url_hash": "abc123",
                          "final_url": "https://example.com/a",
                          "body_bytes": 10,
                          "elapsed_ms": 5
                        }
                        """)
        );
    }

    @Test
    void rejectsNonArrayLinks() {
        assertThrows(
                CrawlResultEventParser.InvalidCrawlResultEventException.class,
                () -> CrawlResultEventParser.parse("""
                        {
                          "url_hash": "abc123",
                          "status_code": 200,
                          "final_url": "https://example.com/a",
                          "body_bytes": 10,
                          "elapsed_ms": 5,
                          "links": "https://example.com/next",
                          "fetched_at": "2026-08-02T03:01:57Z"
                        }
                        """)
        );
    }

    @Test
    void wrapsInvalidJsonWithStableException() {
        assertThrows(
                CrawlResultEventParser.InvalidCrawlResultEventException.class,
                () -> CrawlResultEventParser.parse("{not-json")
        );
    }

    @Test
    void parseOrNullDropsMalformedEventsWithoutThrowing() {
        assertNull(CrawlResultEventParser.parseOrNull("{not-json"));
        assertNull(CrawlResultEventParser.parseOrNull("""
                {
                  "url_hash": "abc123",
                  "status_code": 200,
                  "final_url": "",
                  "url": "",
                  "body_bytes": 10,
                  "elapsed_ms": 5,
                  "links": [],
                  "fetched_at": "2026-08-02T03:01:57Z"
                }
                """));
        assertNull(CrawlResultEventParser.parseOrNull("""
                {
                  "url_hash": "abc123",
                  "status_code": 200,
                  "final_url": "https://example.com/a",
                  "body_bytes": 10,
                  "elapsed_ms": 5,
                  "links": "https://example.com/next",
                  "fetched_at": "2026-08-02T03:01:57Z"
                }
                """));
    }
}
