package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class SeedCandidateProcessorTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        System.setProperty("spark.testing", "true");
        spark = SparkSession.builder()
                .appName("webone-seed-candidate-tests")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
    }

    @AfterAll
    static void stopSpark() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void publishesOnlyHighLinkPagesAsSeedCandidates() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();

        SeedCandidateProcessor.SeedCandidateSummary summary = new SeedCandidateProcessor(publisher)
                .process(cleanDocuments(), 2, 2000L);

        assertEquals(3, summary.checkedDocuments());
        assertEquals(1, summary.publishedFeedback());
        SeedCandidateFeedback feedback = publisher.feedback.get(0);
        assertEquals("seed-hash", feedback.urlHash());
        assertEquals("https://example.com/news", feedback.normalizedUrl());
        assertEquals("example.com", feedback.domain());
        assertEquals(2, feedback.linkCount());
        assertEquals("cleaner-seed-candidate:seed-hash:2000", feedback.eventId());
        assertEquals("cleaner", feedback.source());
    }

    private static Dataset<Row> cleanDocuments() {
        StructType schema = new StructType()
                .add("url_hash", DataTypes.StringType)
                .add("url", DataTypes.StringType)
                .add("domain", DataTypes.StringType)
                .add("links", DataTypes.createArrayType(DataTypes.StringType))
                .add("fetched_at", DataTypes.TimestampType);
        return spark.createDataFrame(
                List.of(
                        RowFactory.create(
                                "seed-hash",
                                "https://example.com/news/?utm_source=x",
                                "example.com",
                                List.of("https://example.com/a", "https://example.com/b", "https://example.com/a#top"),
                                Timestamp.from(Instant.parse("2026-08-09T03:00:00Z"))
                        ),
                        RowFactory.create(
                                "small-hash",
                                "https://example.com/small",
                                "example.com",
                                List.of("https://example.com/a"),
                                Timestamp.from(Instant.parse("2026-08-09T03:00:00Z"))
                        ),
                        RowFactory.create(
                                "",
                                "https://example.com/invalid",
                                "example.com",
                                List.of("https://example.com/a", "https://example.com/b"),
                                Timestamp.from(Instant.parse("2026-08-09T03:00:00Z"))
                        )
                ),
                schema
        );
    }

    private static final class RecordingPublisher implements FeedbackPublisher<SeedCandidateFeedback> {
        private final List<SeedCandidateFeedback> feedback = new ArrayList<>();

        @Override
        public void publish(String key, SeedCandidateFeedback item) {
            assertEquals(item.domain(), key);
            feedback.add(item);
        }
    }
}
