package webone.stream;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class DomainQualityWindowFunctionTest {
    @Test
    void aggregatesEventsInWindow() {
        DomainQualityWindowFunction function = new DomainQualityWindowFunction(5);

        DomainQualityAggregate aggregate = function.aggregate(
                "example.com",
                1000,
                6000,
                List.of(
                        event(200, null, 100),
                        event(204, null, 200),
                        event(404, null, 300),
                        event(503, null, 400),
                        event(null, "timeout", 500)
                )
        );

        assertEquals("example.com", aggregate.getDomain());
        assertEquals(5, aggregate.getWindowSeconds());
        assertEquals(1000, aggregate.getWindowStart());
        assertEquals(6000, aggregate.getWindowEnd());
        assertEquals(5, aggregate.getTotalCount());
        assertEquals(2, aggregate.getSuccessCount());
        assertEquals(1, aggregate.getHttp4xxCount());
        assertEquals(1, aggregate.getHttp5xxCount());
        assertEquals(1, aggregate.getTimeoutCount());
        assertEquals(300.0, aggregate.averageLatencyMs(), 0.0001);
    }

    @Test
    void exportsWindowFieldsForDomainState() {
        DomainQualityWindowFunction function = new DomainQualityWindowFunction(5);

        DomainQualityAggregate aggregate = function.aggregate(
                "example.com",
                1000,
                6000,
                List.of(event(200, null, 100))
        );

        Map<String, Object> payload = aggregate.toMap();

        assertEquals(5L, payload.get("window_seconds"));
        assertEquals(1000L, payload.get("window_start"));
        assertEquals(6000L, payload.get("window_end"));
        assertEquals(1L, payload.get("total_count"));
    }

    @Test
    void rejectsReplayedOrOlderWindows() {
        DomainQualityWindowFunction function = new DomainQualityWindowFunction(5);
        DomainQualityAggregate current = function.aggregate(
                "example.com",
                1000,
                6000,
                List.of(event(200, null, 100))
        );
        DomainFeedbackPolicy.FeedbackState state = new DomainFeedbackPolicy.FeedbackState(
                0,
                1,
                1.0,
                6000
        );

        assertEquals(false, function.isNewerWindow(current, state));

        DomainQualityAggregate newer = function.aggregate(
                "example.com",
                6000,
                11000,
                List.of(event(200, null, 100))
        );
        assertEquals(true, function.isNewerWindow(newer, state));
    }

    private static CrawlResultEvent event(Integer statusCode, String errorType, long latencyMs) {
        return CrawlResultEventTest.event(statusCode, errorType, latencyMs);
    }
}
