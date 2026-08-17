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

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class DomainQualityFeedbackProcessorTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        System.setProperty("spark.testing", "true");
        spark = SparkSession.builder()
                .appName("webone-domain-quality-feedback-tests")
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
    void aggregatesCleanRejectedAndPublishesDomainFeedback() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();

        DomainQualityFeedbackProcessor.DomainQualitySummary summary =
                new DomainQualityFeedbackProcessor(publisher)
                        .process(cleanDocuments(), rejectedDocuments(), 1000L, 2000L);

        assertEquals(2, summary.domainsChecked());
        assertEquals(2, summary.publishedFeedback());

        DomainQualityFeedback example = publisher.feedback.stream()
                .filter(item -> "example.com".equals(item.domain()))
                .findFirst()
                .orElseThrow();
        assertEquals(0.5, example.cleanRate());
        assertEquals(0.25, example.duplicateRate());
        assertEquals(0.25, example.failureRate());
        assertEquals(1.0, example.suggestedQpsMultiplier());
        assertEquals("cleaner-domain:example.com:2000", example.eventId());
        assertEquals("cleaner", example.source());
    }

    @Test
    void suggestsLowerMultiplierForPoorDomain() {
        DomainQualityFeedbackProcessor.DomainCounts counts = new DomainQualityFeedbackProcessor.DomainCounts();
        counts.clean = 1;
        counts.rejected = 9;

        DomainQualityFeedback feedback = DomainQualityFeedbackProcessor.buildFeedback(
                "poor.example",
                counts,
                1000L,
                2000L
        );

        assertEquals(0.1, feedback.cleanRate());
        assertEquals(0.9, feedback.failureRate());
        assertEquals(0.5, feedback.suggestedQpsMultiplier());
    }

    private static Dataset<Row> cleanDocuments() {
        StructType schema = new StructType()
                .add("domain", DataTypes.StringType);
        return spark.createDataFrame(
                List.of(
                        RowFactory.create("example.com"),
                        RowFactory.create("example.com"),
                        RowFactory.create("good.example"),
                        RowFactory.create("good.example")
                ),
                schema
        );
    }

    private static Dataset<Row> rejectedDocuments() {
        StructType schema = new StructType()
                .add("domain", DataTypes.StringType)
                .add("reject_reason", DataTypes.StringType);
        return spark.createDataFrame(
                List.of(
                        RowFactory.create("example.com", "duplicate_content"),
                        RowFactory.create("example.com", "timeout"),
                        RowFactory.create("good.example", "too_short_text")
                ),
                schema
        );
    }

    private static final class RecordingPublisher implements FeedbackPublisher<DomainQualityFeedback> {
        private final List<DomainQualityFeedback> feedback = new ArrayList<>();

        @Override
        public void publish(String key, DomainQualityFeedback item) {
            assertEquals(item.domain(), key);
            feedback.add(item);
        }
    }
}
