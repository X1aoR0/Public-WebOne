package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class LlmDomainQualityFeedbackProcessorTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        System.setProperty("spark.testing", "true");
        spark = SparkSession.builder()
                .appName("webone-llm-domain-quality-feedback-tests")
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
    void publishesOnlyDomainsWithEnoughSampledReviews() throws Exception {
        RecordingPublisher publisher = new RecordingPublisher();
        List<Row> rows = new ArrayList<>();
        addReviews(rows, "poor.example", 25, 5);
        addReviews(rows, "small.example", 10, 10);

        Dataset<Row> reviews = spark.createDataFrame(rows, LlmReviewSchema.schema());
        LlmDomainQualityFeedbackProcessor.DomainQualitySummary summary =
                new LlmDomainQualityFeedbackProcessor(publisher)
                        .process(reviews, 1000L, 2000L);

        assertEquals(2, summary.domainsChecked());
        assertEquals(1, summary.publishedFeedback());
        assertEquals(1, publisher.feedback.size());
        LlmDomainQualityFeedback feedback = publisher.feedback.get(0);
        assertEquals("poor.example", feedback.domain());
        assertEquals(25, feedback.sampledReviewCount());
        assertEquals(5, feedback.acceptedCount());
        assertEquals(20, feedback.rejectedCount());
        assertEquals(0.2, feedback.trainingYieldRate(), 0.0001);
        assertEquals(0.25, feedback.qualityFactor(), 0.0001);
        assertEquals("quality_base_qps", feedback.feedbackType());
        assertEquals("cleaner", feedback.source());
    }

    @Test
    void mapsTrainingYieldToMvpQualityFactors() {
        assertEquals(1.0, LlmDomainQualityFeedbackProcessor.qualityFactor(0.70), 0.0001);
        assertEquals(0.5, LlmDomainQualityFeedbackProcessor.qualityFactor(0.40), 0.0001);
        assertEquals(0.25, LlmDomainQualityFeedbackProcessor.qualityFactor(0.20), 0.0001);
        assertEquals(0.1, LlmDomainQualityFeedbackProcessor.qualityFactor(0.19), 0.0001);
    }

    private static void addReviews(List<Row> rows, String domain, int total, int accepted) {
        for (int index = 0; index < total; index++) {
            boolean isAccepted = index < accepted;
            rows.add(RowFactory.create(
                    "https://" + domain + "/" + index,
                    domain + "-" + index,
                    "https://" + domain + "/" + index,
                    domain,
                    "Title",
                    "prepared",
                    "body-sha",
                    "s3a://webone/raw/body.html",
                    java.sql.Timestamp.valueOf("2026-08-14 08:00:00"),
                    "cleaner-llm-qa-sso-v1",
                    isAccepted ? "deepseek-chat" : "local-filter",
                    isAccepted ? "accept" : "reject",
                    isAccepted ? "content_page" : "blocked_or_error",
                    isAccepted ? 90 : 0,
                    0.9,
                    isAccepted ? "training text" : null,
                    isAccepted ? "useful" : "failed",
                    10,
                    java.sql.Timestamp.valueOf("2026-08-14 08:01:00")
            ));
        }
    }

    private static final class RecordingPublisher implements FeedbackPublisher<LlmDomainQualityFeedback> {
        private final List<LlmDomainQualityFeedback> feedback = new ArrayList<>();

        @Override
        public void publish(String key, LlmDomainQualityFeedback item) {
            assertEquals(item.domain(), key);
            feedback.add(item);
        }
    }
}
