package webone.stream;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CrawlQualityJobTest {
    @Test
    void resolvesConfigFromEnvironmentWhenArgAbsent() {
        Map<String, String> env = Map.of(
                "WEBONE_KAFKA_BOOTSTRAP", "10.0.0.11:9092",
                "WEBONE_CRAWL_RESULTS_TOPIC", "crawl_results_env",
                "WEBONE_DOMAIN_FEEDBACK_TOPIC", "domain_feedback_env",
                "WEBONE_STREAM_WINDOW_SECONDS", "120",
                "WEBONE_STREAM_PARALLELISM", "2"
        );

        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{}, env);

        assertEquals("10.0.0.11:9092", config.bootstrapServers());
        assertEquals("crawl_results_env", config.topic());
        assertEquals("domain_feedback_env", config.feedbackTopic());
        assertEquals(120, config.windowSeconds());
        assertEquals(2, config.parallelism());
    }

    @Test
    void commandLineArgOverridesEnvironment() {
        Map<String, String> env = Map.of("WEBONE_KAFKA_BOOTSTRAP", "10.0.0.11:9092");

        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(
                new String[]{"--bootstrap-servers", "cli:9092"}, env);

        assertEquals("cli:9092", config.bootstrapServers());
    }

    @Test
    void blankEnvValueFallsBackToDefault() {
        Map<String, String> env = Map.of("WEBONE_CRAWL_RESULTS_TOPIC", "   ");

        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{}, env);

        assertEquals("crawl_results", config.topic());
    }

    @Test
    void usesLocalDefaults() {
        // 传空 env,确保默认值断言不受宿主机 WEBONE_* 环境变量干扰。
        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{}, Map.of());

        assertEquals("localhost:9092", config.bootstrapServers());
        assertEquals("crawl_results", config.topic());
        assertEquals("domain_feedback", config.feedbackTopic());
        assertEquals("webone-stream-local", config.groupId());
        assertEquals("kafka", config.sink());
        assertTrue(config.isKafkaSink());
        assertEquals(300, config.windowSeconds());
        assertEquals(60, config.watermarkOutOfOrdernessSeconds());
        assertEquals(1, config.parallelism());
        assertEquals(18081, config.healthPort());
    }

    @Test
    void parsesFeedbackTopicAndSink() {
        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{
                "--feedback-topic", "domain_feedback_dev",
                "--sink", "print",
        }, Map.of());

        assertEquals("domain_feedback_dev", config.feedbackTopic());
        assertEquals("print", config.sink());
        assertFalse(config.isKafkaSink());
    }

    @Test
    void rejectsUnknownSink() {
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"--sink", "redis"})
        );
    }

    @Test
    void parsesExplicitArgsWithSpaceSeparatedValues() {
        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{
                "--bootstrap-servers", "redpanda:9092",
                "--topic", "crawl_results_dev",
                "--group-id", "webone-stream-test",
                "--window-seconds", "5",
                "--watermark-out-of-orderness-seconds", "2",
        });

        assertEquals("redpanda:9092", config.bootstrapServers());
        assertEquals("crawl_results_dev", config.topic());
        assertEquals("webone-stream-test", config.groupId());
        assertEquals(5, config.windowSeconds());
        assertEquals(2, config.watermarkOutOfOrdernessSeconds());
    }

    @Test
    void parsesExplicitArgsWithEqualsSyntax() {
        CrawlQualityJob.JobConfig config = CrawlQualityJob.JobConfig.fromArgs(new String[]{
                "--bootstrap-servers=redpanda:9092",
                "--topic=crawl_results_dev",
                "--group-id=webone-stream-test",
                "--window-seconds=10",
                "--watermark-out-of-orderness-seconds=3",
        });

        assertEquals("redpanda:9092", config.bootstrapServers());
        assertEquals("crawl_results_dev", config.topic());
        assertEquals("webone-stream-test", config.groupId());
        assertEquals(10, config.windowSeconds());
        assertEquals(3, config.watermarkOutOfOrdernessSeconds());
    }

    @Test
    void rejectsMissingArgumentValues() {
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"--topic"})
        );
    }

    @Test
    void rejectsUnexpectedPositionalArgs() {
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"crawl_results"})
        );
    }

    @Test
    void rejectsInvalidWindowSeconds() {
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"--window-seconds", "0"})
        );
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"--window-seconds", "abc"})
        );
        assertThrows(IllegalArgumentException.class, () ->
                CrawlQualityJob.JobConfig.fromArgs(new String[]{"--watermark-out-of-orderness-seconds", "0"})
        );
    }
}
