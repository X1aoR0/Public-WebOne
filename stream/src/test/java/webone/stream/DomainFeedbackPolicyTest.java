package webone.stream;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DomainFeedbackPolicyTest {
    @Test
    void keepsSmallSamplesAsInsufficientData() {
        DomainQualityAggregate metrics = aggregate(0, 60_000, 2, 0, 0, 0);

        DomainFeedbackPolicy.Evaluation evaluation = DomainFeedbackPolicy.evaluate(
                metrics,
                null
        );

        assertEquals("insufficient_data", evaluation.feedback().getHealthState());
        assertEquals(1.0, evaluation.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals(0, evaluation.feedback().getConsecutiveBadWindows());
    }

    @Test
    void lowersMultiplierForConsecutiveBadWindows() {
        DomainFeedbackPolicy.Evaluation first = DomainFeedbackPolicy.evaluate(
                aggregate(0, 60_000, 15, 0, 5, 0),
                null
        );
        DomainFeedbackPolicy.Evaluation second = DomainFeedbackPolicy.evaluate(
                aggregate(60_000, 120_000, 13, 0, 7, 0),
                first.nextState()
        );

        assertEquals("degraded", first.feedback().getHealthState());
        assertEquals("high_429_rate", first.feedback().getReason());
        assertEquals(0.5, first.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals(1, first.feedback().getConsecutiveBadWindows());

        assertEquals("unhealthy", second.feedback().getHealthState());
        assertEquals(0.1, second.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals(2, second.feedback().getConsecutiveBadWindows());
    }

    @Test
    void recoversDirectlyWhenDegradedWindowIsNotConsecutive() {
        DomainFeedbackPolicy.Evaluation degraded = DomainFeedbackPolicy.evaluate(
                aggregate(0, 60_000, 15, 0, 5, 0),
                null
        );
        DomainFeedbackPolicy.Evaluation recovered = DomainFeedbackPolicy.evaluate(
                aggregate(60_000, 120_000, 20, 0, 0, 0),
                degraded.nextState()
        );

        assertEquals("healthy", recovered.feedback().getHealthState());
        assertEquals(1.0, recovered.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals(0, recovered.feedback().getConsecutiveBadWindows());
    }

    @Test
    void recoversFromUnhealthyOnHealthyWindow() {
        DomainFeedbackPolicy.Evaluation firstBad = DomainFeedbackPolicy.evaluate(
                aggregate(0, 60_000, 15, 0, 5, 0),
                null
        );
        DomainFeedbackPolicy.Evaluation unhealthy = DomainFeedbackPolicy.evaluate(
                aggregate(60_000, 120_000, 15, 0, 5, 0),
                firstBad.nextState()
        );
        DomainFeedbackPolicy.Evaluation recovered = DomainFeedbackPolicy.evaluate(
                aggregate(120_000, 180_000, 20, 0, 0, 0),
                unhealthy.nextState()
        );

        assertEquals("unhealthy", unhealthy.feedback().getHealthState());
        assertEquals(0.1, unhealthy.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals("healthy", recovered.feedback().getHealthState());
        assertEquals(1.0, recovered.feedback().getSuggestedQpsMultiplier(), 0.0001);
        assertEquals(0, recovered.feedback().getConsecutiveBadWindows());
        assertEquals(1, recovered.feedback().getConsecutiveHealthyWindows());
    }

    @Test
    void emitsSchedulerFeedbackContract() {
        DomainFeedbackPolicy.Evaluation evaluation = DomainFeedbackPolicy.evaluate(
                aggregate(0, 60_000, 15, 5, 0, 0),
                null
        );

        Map<String, Object> payload = evaluation.feedback().toMap();

        assertEquals("example.com", payload.get("domain"));
        assertEquals("degraded", payload.get("health_state"));
        assertEquals("high_403_rate", payload.get("reason"));
        assertEquals(20L, payload.get("sample_count"));
        assertEquals(60_000L, payload.get("source_window_end_ms"));
        assertTrue(payload.get("metrics") instanceof Map);
    }

    private static DomainQualityAggregate aggregate(
            long windowStart,
            long windowEnd,
            int successCount,
            int forbiddenCount,
            int rateLimitedCount,
            int timeoutCount
    ) {
        DomainQualityAggregate aggregate = new DomainQualityAggregate(
                "example.com",
                (windowEnd - windowStart) / 1000,
                windowStart,
                windowEnd
        );
        for (int index = 0; index < successCount; index++) {
            aggregate.add(event(200, null));
        }
        for (int index = 0; index < forbiddenCount; index++) {
            aggregate.add(event(403, null));
        }
        for (int index = 0; index < rateLimitedCount; index++) {
            aggregate.add(event(429, null));
        }
        for (int index = 0; index < timeoutCount; index++) {
            aggregate.add(event(null, "timeout"));
        }
        return aggregate;
    }

    private static CrawlResultEvent event(Integer statusCode, String errorType) {
        return CrawlResultEventTest.event(statusCode, errorType, 100);
    }
}
