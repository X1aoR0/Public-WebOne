package webone.stream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CrawlResultEventTest {
    @Test
    void parsesCurrentFetcherJson() throws Exception {
        CrawlResultEvent event = CrawlResultEvent.fromJson("""
                {
                  "url_hash": "abc123",
                  "task_id": "task-1",
                  "status_code": 200,
                  "error_type": null,
                  "final_url": "https://example.com/a",
                  "body_path": "data/raw/example.html",
                  "metadata_path": "data/raw/example.metadata.json",
                  "body_sha256": "body-hash",
                  "body_bytes": 48213,
                  "elapsed_ms": 312,
                  "links": ["https://example.com/next"],
                  "fetched_at": "2026-08-02T03:01:57Z"
                }
                """);

        assertEquals("abc123", event.getUrlHash());
        assertEquals("https://example.com/a", event.getFinalUrl());
        assertEquals("example.com", event.getDomain());
        assertEquals(200, event.getStatusCode());
        assertEquals(312, event.getElapsedMs());
        assertEquals("", event.getContentType());
        assertEquals(48213, event.getBodySize());
        assertEquals("body-hash", event.getBodySha256());
        assertEquals("data/raw/example.html", event.getBodyPath());
        assertNull(event.getErrorType());
        assertEquals(1, event.getDiscoveredLinksCount());
        assertEquals(1785639717000L, event.getFetchedAt());
        assertTrue(event.isSuccessfulFetch());
    }

    @Test
    void classifiesErrorsAndStatusFamilies() {
        CrawlResultEvent timeout = event(null, "timeout", 100);
        CrawlResultEvent notFound = event(404, null, 80);
        CrawlResultEvent serverError = event(503, null, 90);
        CrawlResultEvent redirect = event(302, null, 60);

        assertTrue(timeout.isTimeout());
        assertFalse(timeout.isSuccessfulFetch());
        assertTrue(notFound.isHttp4xx());
        assertTrue(serverError.isHttp5xx());
        assertTrue(redirect.isSuccessfulFetch());
    }

    static CrawlResultEvent event(Integer statusCode, String errorType, long latencyMs) {
        return new CrawlResultEvent(
                "hash-" + statusCode + "-" + errorType,
                "https://example.com/page",
                "example.com",
                statusCode,
                latencyMs,
                "text/html",
                1000,
                "body-hash",
                "raw_body/example.html",
                errorType,
                3,
                1780000000
        );
    }
}
