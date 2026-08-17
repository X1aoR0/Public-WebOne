package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;

final class CleanerTopDocumentsTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .appName("webone-cleaner-top-documents-tests")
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
    void selectsTopTenWithDeterministicQualityOrdering() {
        List<TopDocumentFixture> fixtures = new ArrayList<>();
        for (int index = 0; index < 12; index++) {
            fixtures.add(new TopDocumentFixture(
                    "https://example.com/" + index,
                    "example.com",
                    "Title " + index,
                    "Main " + index,
                    "2026-08-14T0" + index % 10 + ":00:00Z",
                    index == 11 ? 1.0 : 0.9,
                    "high",
                    List.of("ok"),
                    "article",
                    1_000L + index,
                    1_100L + index,
                    "Body " + index
            ));
        }

        Dataset<Row> selected = CleanerTopDocuments.select(
                spark.createDataset(fixtures, Encoders.bean(TopDocumentFixture.class)).toDF()
                        .withColumnRenamed("fetchedAt", "fetched_at")
                        .withColumnRenamed("mainText", "main_text")
                        .withColumnRenamed("mainTextLength", "main_text_length")
                        .withColumnRenamed("mainTitle", "main_title")
                        .withColumnRenamed("pageType", "page_type")
                        .withColumnRenamed("qualityReasons", "quality_reasons")
                        .withColumnRenamed("qualityScore", "quality_score")
                        .withColumnRenamed("qualityTier", "quality_tier")
                        .withColumnRenamed("textLength", "text_length")
        );
        List<Row> rows = selected.select("url", "quality_score", "main_text_length")
                .orderBy(col("quality_score").desc(), col("main_text_length").desc())
                .collectAsList();

        assertEquals(10, rows.size());
        assertEquals("https://example.com/11", rows.get(0).getString(0));
        assertEquals("https://example.com/2", rows.get(rows.size() - 1).getString(0));
    }

    public static final class TopDocumentFixture {
        private String url;
        private String domain;
        private String title;
        private String mainTitle;
        private String fetchedAt;
        private double qualityScore;
        private String qualityTier;
        private List<String> qualityReasons;
        private String pageType;
        private long mainTextLength;
        private long textLength;
        private String mainText;

        public TopDocumentFixture() {
        }

        TopDocumentFixture(
                String url,
                String domain,
                String title,
                String mainTitle,
                String fetchedAt,
                double qualityScore,
                String qualityTier,
                List<String> qualityReasons,
                String pageType,
                long mainTextLength,
                long textLength,
                String mainText
        ) {
            this.url = url;
            this.domain = domain;
            this.title = title;
            this.mainTitle = mainTitle;
            this.fetchedAt = fetchedAt;
            this.qualityScore = qualityScore;
            this.qualityTier = qualityTier;
            this.qualityReasons = qualityReasons;
            this.pageType = pageType;
            this.mainTextLength = mainTextLength;
            this.textLength = textLength;
            this.mainText = mainText;
        }

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public String getDomain() {
            return domain;
        }

        public void setDomain(String domain) {
            this.domain = domain;
        }

        public String getTitle() {
            return title;
        }

        public void setTitle(String title) {
            this.title = title;
        }

        public String getMainTitle() {
            return mainTitle;
        }

        public void setMainTitle(String mainTitle) {
            this.mainTitle = mainTitle;
        }

        public String getFetchedAt() {
            return fetchedAt;
        }

        public void setFetchedAt(String fetchedAt) {
            this.fetchedAt = fetchedAt;
        }

        public double getQualityScore() {
            return qualityScore;
        }

        public void setQualityScore(double qualityScore) {
            this.qualityScore = qualityScore;
        }

        public String getQualityTier() {
            return qualityTier;
        }

        public void setQualityTier(String qualityTier) {
            this.qualityTier = qualityTier;
        }

        public List<String> getQualityReasons() {
            return qualityReasons;
        }

        public void setQualityReasons(List<String> qualityReasons) {
            this.qualityReasons = qualityReasons;
        }

        public String getPageType() {
            return pageType;
        }

        public void setPageType(String pageType) {
            this.pageType = pageType;
        }

        public long getMainTextLength() {
            return mainTextLength;
        }

        public void setMainTextLength(long mainTextLength) {
            this.mainTextLength = mainTextLength;
        }

        public long getTextLength() {
            return textLength;
        }

        public void setTextLength(long textLength) {
            this.textLength = textLength;
        }

        public String getMainText() {
            return mainText;
        }

        public void setMainText(String mainText) {
            this.mainText = mainText;
        }
    }
}
