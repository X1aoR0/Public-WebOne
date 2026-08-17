package webone.stream;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DomainQualityAggregateTest {
    @Test
    void aggregatesDomainQualityCounters() {
        DomainQualityAggregate aggregate = new DomainQualityAggregate("example.com", 300, 1000, 1300)
                .add(event(200, null, 100))
                .add(event(204, null, 200))
                .add(event(403, null, 300))
                .add(event(429, null, 350))
                .add(event(503, null, 400))
                .add(event(null, "timeout", 500));

        assertEquals(6, aggregate.getTotalCount());
        assertEquals(2, aggregate.getSuccessCount());
        assertEquals(2, aggregate.getHttp4xxCount());
        assertEquals(1, aggregate.getHttp5xxCount());
        assertEquals(1, aggregate.getTimeoutCount());
        assertEquals(1, aggregate.getForbiddenCount());
        assertEquals(1, aggregate.getRateLimitedCount());
        assertEquals(0, aggregate.getOther4xxCount());
        assertEquals(500, aggregate.getMaxLatencyMs());
        assertEquals(2.0 / 6.0, aggregate.successRate(), 0.0001);
        assertEquals(1.0 / 6.0, aggregate.forbiddenRate(), 0.0001);
        assertEquals(1.0 / 6.0, aggregate.rateLimitedRate(), 0.0001);
        assertEquals(1.0 / 6.0, aggregate.timeoutRate(), 0.0001);
        assertEquals(308.3333, aggregate.averageLatencyMs(), 0.0001);
    }

    @Test
    void separatesForbiddenAndRateLimitedResponses() {
        DomainQualityAggregate aggregate = new DomainQualityAggregate("example.com", 300, 1000, 1300);
        aggregate.add(event(403, null, 100));
        aggregate.add(event(429, null, 100));
        aggregate.add(event(404, null, 100));

        assertEquals(3, aggregate.getHttp4xxCount());
        assertEquals(1, aggregate.getForbiddenCount());
        assertEquals(1, aggregate.getRateLimitedCount());
        assertEquals(1, aggregate.getOther4xxCount());
        assertEquals(1.0 / 3.0, aggregate.forbiddenRate(), 0.0001);
        assertEquals(1.0 / 3.0, aggregate.rateLimitedRate(), 0.0001);
    }

    @Test
    void exportsStableFactPayloadFields() throws Exception {
        DomainQualityAggregate aggregate = new DomainQualityAggregate("example.com", 300, 1000, 1300)
                .add(event(403, null, 100))
                .add(event(429, null, 800));

        Map<String, Object> payload = aggregate.toMap();

        assertEquals("example.com", payload.get("domain"));
        assertEquals(300L, payload.get("window_seconds"));
        assertEquals(2L, payload.get("total_count"));
        assertEquals(1L, payload.get("403_count"));
        assertEquals(1L, payload.get("429_count"));
        assertEquals(0L, payload.get("other_4xx_count"));
        assertEquals(800L, payload.get("max_latency_ms"));
        assertTrue(aggregate.toJson().contains("\"domain\":\"example.com\""));
        assertTrue(aggregate.toJson().contains("\"429_count\":1"));
    }

    @Test
    void rejectsEventsFromDifferentDomains() {
        DomainQualityAggregate aggregate = new DomainQualityAggregate("example.com", 300, 1000, 1300);
        CrawlResultEvent otherDomain = new CrawlResultEvent(
                "hash",
                "https://other.example/a",
                "other.example",
                200,
                100,
                "text/html",
                1000,
                "body-hash",
                "raw_body/other.html",
                null,
                1,
                1780000000
        );

        assertThrows(IllegalArgumentException.class, () -> aggregate.add(otherDomain));
    }

    private static CrawlResultEvent event(Integer statusCode, String errorType, long latencyMs) {
        return CrawlResultEventTest.event(statusCode, errorType, latencyMs);
    }
}
