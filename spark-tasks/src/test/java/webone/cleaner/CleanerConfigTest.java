package webone.cleaner;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CleanerConfigTest {
    @Test
    void preservesS3aUrisAndUsesDefaults() {
        CleanerConfig config = CleanerConfig.fromArgs(
                new String[]{
                        "--metadata-input", "s3a://webone/raw/crawl/date=2026-08-09/hour=03/meta/",
                        "--body-input", "s3a://webone/raw/crawl/date=2026-08-09/hour=03/html/",
                        "--output", "s3a://webone/silver/basic_text/run=1/"
                },
                Map.of()
        );

        assertEquals("s3a://webone/raw/crawl/date=2026-08-09/hour=03/meta/", config.metadataInput());
        assertEquals("s3a://webone/raw/crawl/date=2026-08-09/hour=03/html/", config.bodyInput());
        assertEquals("s3a://webone/silver/basic_text/run=1/", config.output());
        assertEquals("parquet", config.outputFormat());
        assertEquals("local[*]", config.master());
        assertEquals(16, config.shufflePartitions());
        assertTrue(config.hasBodyInput());
        assertEquals(false, config.seedFreshnessEnabled());
    }

    @Test
    void commandLineOverridesEnvironment() {
        CleanerConfig config = CleanerConfig.fromArgs(
                new String[]{
                        "--metadata-input", "/cli/meta",
                        "--output", "/cli/out",
                        "--shuffle-partitions", "8"
                },
                Map.of(
                        "WEBONE_CLEANER_METADATA_INPUT", "/env/meta",
                        "WEBONE_CLEANER_OUTPUT", "/env/out",
                        "WEBONE_CLEANER_SHUFFLE_PARTITIONS", "32"
                )
        );

        assertEquals("/cli/meta", config.metadataInput());
        assertEquals("/cli/out", config.output());
        assertEquals(8, config.shufflePartitions());
    }

    @Test
    void rejectsMissingRequiredArguments() {
        assertThrows(
                IllegalArgumentException.class,
                () -> CleanerConfig.fromArgs(new String[]{"--output", "/tmp/out"}, Map.of())
        );
        assertThrows(
                IllegalArgumentException.class,
                () -> CleanerConfig.fromArgs(
                        new String[]{"--metadata-input", "/tmp/meta", "--output", "/tmp/out",
                                "--shuffle-partitions", "0"},
                        Map.of()
                )
        );
    }

    @Test
    void parsesSeedFreshnessConfiguration() {
        CleanerConfig config = CleanerConfig.fromArgs(
                new String[]{
                        "--metadata-input", "/tmp/meta",
                        "--output", "/tmp/out",
                        "--seed-freshness-enabled", "true",
                        "--seed-freshness-jdbc-url", "jdbc:mysql://mysql:3306/webone_policy",
                        "--seed-freshness-mysql-user", "webone",
                        "--seed-freshness-mysql-password", "secret",
                        "--seed-freshness-kafka-bootstrap", "redpanda:9092",
                        "--feedback-window-end-ms", "1780003600000"
                },
                Map.of()
        );

        assertTrue(config.seedFreshnessEnabled());
        assertEquals("jdbc:mysql://mysql:3306/webone_policy", config.seedFreshnessJdbcUrl());
        assertEquals("webone", config.seedFreshnessMysqlUser());
        assertEquals("secret", config.seedFreshnessMysqlPassword());
        assertEquals("redpanda:9092", config.feedbackKafkaBootstrap());
        assertEquals("cleaner_seed_freshness", config.seedFreshnessTopic());
        assertEquals(1780003600000L, config.feedbackWindowEndMs());
    }

    @Test
    void parsesDomainQualityAndSeedCandidateConfiguration() {
        CleanerConfig config = CleanerConfig.fromArgs(
                new String[]{
                        "--metadata-input", "/tmp/meta",
                        "--output", "/tmp/out",
                        "--feedback-kafka-bootstrap", "redpanda:9092",
                        "--domain-quality-enabled", "true",
                        "--seed-candidate-enabled", "true",
                        "--seed-candidate-min-link-count", "25",
                        "--feedback-window-end-ms", "1780003600000"
                },
                Map.of()
        );

        assertTrue(config.domainQualityEnabled());
        assertEquals("domain_feedback", config.domainQualityTopic());
        assertTrue(config.seedCandidateEnabled());
        assertEquals("cleaner_seed_candidate", config.seedCandidateTopic());
        assertEquals(25, config.seedCandidateMinLinkCount());
        assertEquals("redpanda:9092", config.feedbackKafkaBootstrap());
    }

    @Test
    void rejectsIncompleteSeedFreshnessConfiguration() {
        assertThrows(
                IllegalArgumentException.class,
                () -> CleanerConfig.fromArgs(
                        new String[]{
                                "--metadata-input", "/tmp/meta",
                                "--output", "/tmp/out",
                                "--seed-freshness-enabled", "true"
                        },
                        Map.of()
                )
        );
    }
}
