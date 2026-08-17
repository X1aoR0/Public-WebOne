package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

final class SeedFreshnessCalculatorTest {
    @Test
    void normalizesLinksConservatively() {
        List<String> normalized = LinkNormalizer.normalizeLinks(List.of(
                "HTTPS://Example.com:443/a/?utm_source=x&b=2&a=1#section",
                "https://example.com/a?b=2&a=1",
                "http://example.com:80/path/",
                "not a url"
        ));

        assertEquals(
                List.of(
                        "http://example.com/path",
                        "https://example.com/a?a=1&b=2"
                ),
                normalized
        );
    }

    @Test
    void computesDiffCountsAgainstPreviousSnapshot() {
        SeedLinkSnapshot previous = new SeedLinkSnapshot(
                "hash",
                "https://example.com",
                "example.com",
                "old",
                3,
                List.of("https://example.com/a", "https://example.com/b", "https://example.com/c"),
                1000.0,
                1000L,
                1000.0
        );

        SeedFreshnessFeedback feedback = SeedFreshnessCalculator.buildFeedback(
                "hash",
                "https://example.com",
                "example.com",
                2000.0,
                2000L,
                List.of("https://example.com/b", "https://example.com/c", "https://example.com/d"),
                previous
        );

        assertEquals(3, feedback.linkCount());
        assertEquals(1, feedback.newLinkCount());
        assertEquals(1, feedback.removedLinkCount());
        assertEquals(2, feedback.stableLinkCount());
        assertEquals(64, feedback.linkSetHash().length());
        assertEquals("cleaner-seed-freshness:hash:2000", feedback.eventId());
    }

    @Test
    void exposesPolicyControllerCompatiblePayloadKeys() {
        SeedFreshnessFeedback feedback = new SeedFreshnessFeedback(
                "event-1",
                "hash",
                "https://example.com",
                "example.com",
                1000.0,
                2,
                1,
                0,
                1,
                "abc",
                2000L
        );

        var payload = KafkaSeedFreshnessPublisher.toPayloadMap(feedback);

        assertEquals("event-1", payload.get("event_id"));
        assertEquals("hash", payload.get("url_hash"));
        assertEquals("https://example.com", payload.get("normalized_url"));
        assertEquals(1, payload.get("new_link_count"));
        assertEquals(2000L, payload.get("window_end_ms"));
        assertFalse(payload.containsKey("eventId"));
    }
}
