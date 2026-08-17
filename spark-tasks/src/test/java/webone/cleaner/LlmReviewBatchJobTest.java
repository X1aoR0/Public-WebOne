package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;

final class LlmReviewBatchJobTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .appName("webone-llm-review-batch-tests")
                .master("local[2]")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
    }

    @AfterAll
    static void stopSpark() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void mapsAcceptedReviewsToTopDocumentsOrderedByLlmScore() {
        Dataset<Row> reviews = spark.createDataFrame(List.of(
                review("https://example.com/a", "hash-a", "example.com", "accept", "content_page",
                        75, "Text A", "Title A", "good"),
                review("https://example.com/b", "hash-b", "example.com", "accept", "content_page",
                        95, "Text B with more training value", "Title B", "great"),
                review("https://example.com/c", "hash-c", "example.com", "reject", "sso_or_login",
                        5, null, "Title C", "login page")
        ), LlmReviewSchema.schema());

        Dataset<Row> clean = LlmReviewBatchJob.acceptedDocuments(reviews);
        List<Row> top = CleanerTopDocuments.select(clean)
                .select("url", "quality_score", "quality_tier", "main_text")
                .orderBy(col("quality_score").desc())
                .collectAsList();

        assertEquals(2, top.size());
        assertEquals("https://example.com/b", top.get(0).getString(0));
        assertEquals(0.95, top.get(0).getDouble(1), 0.0001);
        assertEquals("high", top.get(0).getString(2));
        assertEquals("Text B with more training value", top.get(0).getString(3));
        ArrayType linksType = (ArrayType) clean.schema().apply("links").dataType();
        assertEquals(DataTypes.StringType, linksType.elementType());

        Dataset<Row> rejected = LlmReviewBatchJob.rejectedDocuments(reviews);
        assertEquals(1, rejected.count());
        assertEquals("login page", rejected.select("reject_reason").first().getString(0));
    }

    @Test
    void collectMetricsUsesLlmScoreAndDecisionCounts() {
        Dataset<Row> reviews = spark.createDataFrame(List.of(
                review("https://example.com/a", "hash-a", "example.com", "accept", "content_page",
                        90, "Text A", "Title A", "good"),
                review("https://example.com/b", "hash-b", "example.com", "reject", "junk_page",
                        10, null, "Title B", "junk")
        ), LlmReviewSchema.schema());

        Map<String, Object> metrics = LlmReviewBatchJob.collectMetrics(
                reviews,
                LlmReviewBatchJob.acceptedDocuments(reviews),
                LlmReviewBatchJob.rejectedDocuments(reviews)
        );

        assertEquals("llm_review", metrics.get("source"));
        assertEquals(2L, metrics.get("review_count"));
        assertEquals(1L, metrics.get("clean_count"));
        assertEquals(1L, metrics.get("rejected_count"));
        assertEquals(0.5, (double) metrics.get("accept_rate"), 0.0001);
    }

    private static Row review(
            String url,
            String urlHash,
            String domain,
            String decision,
            String pageType,
            int score,
            String trainingText,
            String title,
            String reason
    ) {
        return org.apache.spark.sql.RowFactory.create(
                url,
                urlHash,
                url,
                domain,
                title,
                "prepared",
                "body-sha",
                "s3a://webone/raw/body.html",
                java.sql.Timestamp.valueOf("2026-08-14 08:00:00"),
                "cleaner-llm-qa-sso-v1",
                "deepseek-chat",
                decision,
                pageType,
                score,
                0.9,
                trainingText,
                reason,
                10,
                java.sql.Timestamp.valueOf("2026-08-14 08:01:00")
        );
    }
}
