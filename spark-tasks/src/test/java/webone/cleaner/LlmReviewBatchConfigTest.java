package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LlmReviewBatchConfigTest {
    @Test
    void parsesRequiredArgsAndDefaults() {
        LlmReviewBatchConfig config = LlmReviewBatchConfig.fromArgs(
                new String[]{
                        "--review-input", "s3a://webone/silver/llm_review/date=2026-08-14/hour=08",
                        "--output", "s3a://webone/silver/basic_text/run=2026-08-14T08"
                },
                Map.of("WEBONE_CLEANER_FEEDBACK_KAFKA_BOOTSTRAP", "redpanda:9092")
        );

        assertEquals("s3a://webone/silver/llm_review/date=2026-08-14/hour=08", config.reviewInput());
        assertEquals("s3a://webone/silver/basic_text/run=2026-08-14T08", config.output());
        assertEquals("parquet", config.outputFormat());
        assertEquals("local[*]", config.master());
        assertEquals(16, config.shufflePartitions());
        assertTrue(config.domainQualityEnabled());
        assertEquals(1786694400000L, config.feedbackWindowStartMs());
        assertEquals(1786698000000L, config.feedbackWindowEndMs());
    }

    @Test
    void commandLineOverridesEnvironment() {
        LlmReviewBatchConfig config = LlmReviewBatchConfig.fromArgs(
                new String[]{
                        "--review-input", "/cli/date=2026-08-14/hour=08",
                        "--output", "/cli/out",
                        "--shuffle-partitions", "8"
                },
                Map.of(
                        "WEBONE_LLM_REVIEW_INPUT", "/env/review",
                        "WEBONE_LLM_REVIEW_OUTPUT", "/env/out",
                        "WEBONE_CLEANER_SHUFFLE_PARTITIONS", "32",
                        "WEBONE_CLEANER_FEEDBACK_KAFKA_BOOTSTRAP", "redpanda:9092"
                )
        );

        assertEquals("/cli/date=2026-08-14/hour=08", config.reviewInput());
        assertEquals("/cli/out", config.output());
        assertEquals(8, config.shufflePartitions());
    }

    @Test
    void parsesDomainQualityConfiguration() {
        LlmReviewBatchConfig config = LlmReviewBatchConfig.fromArgs(
                new String[]{
                        "--review-input", "/review",
                        "--output", "/out",
                        "--domain-quality-enabled", "true",
                        "--feedback-kafka-bootstrap", "redpanda:9092",
                        "--domain-quality-topic", "domain_feedback",
                        "--feedback-window-end-ms", "1780003600000"
                },
                Map.of()
        );

        assertTrue(config.domainQualityEnabled());
        assertEquals("redpanda:9092", config.feedbackKafkaBootstrap());
        assertEquals("domain_feedback", config.domainQualityTopic());
        assertEquals(1780003600000L, config.feedbackWindowEndMs());
    }

    @Test
    void rejectsMissingRequiredArgs() {
        assertThrows(
                IllegalArgumentException.class,
                () -> LlmReviewBatchConfig.fromArgs(new String[]{"--output", "/out"}, Map.of())
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> LlmReviewBatchConfig.fromArgs(new String[]{"--review-input", "/review"}, Map.of())
        );
    }

    @Test
    void allowsNonPartitionInputWhenDomainQualityIsDisabled() {
        LlmReviewBatchConfig config = LlmReviewBatchConfig.fromArgs(
                new String[]{
                        "--review-input", "/review",
                        "--output", "/out",
                        "--domain-quality-enabled", "false"
                },
                Map.of()
        );

        assertEquals(false, config.domainQualityEnabled());
    }

    @Test
    void rejectsNonPartitionInputWhenDomainQualityIsEnabled() {
        assertThrows(
                IllegalArgumentException.class,
                () -> LlmReviewBatchConfig.fromArgs(
                        new String[]{"--review-input", "/review", "--output", "/out"},
                        Map.of()
                )
        );
    }
}
