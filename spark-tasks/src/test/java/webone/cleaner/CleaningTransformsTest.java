package webone.cleaner;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CleaningTransformsTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        System.setProperty("spark.testing", "true");
        spark = SparkSession.builder()
                .appName("webone-cleaner-tests")
                .master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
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
    void extractsBasicTextAndRejectsShortDocuments(@TempDir Path tempDir) throws Exception {
        Path bodyDirectory = Files.createDirectories(tempDir.resolve("html"));
        String longHash = "hash-long";
        String shortHash = "hash-short";
        Files.writeString(
                bodyDirectory.resolve(longHash + ".html"),
                """
                        <!doctype html>
                        <html>
                          <head><title>WebOne 测试文章</title></head>
                          <body>
                            <script>window.secret = "ignore";</script>
                            <article class="content">
                              <h1>WebOne 测试文章</h1>
                              <p>这是一段用于验证 Java Spark Cleaner 正文抽取能力的长文本。</p>
                              <p>它需要足够长，才能通过当前 too_short_text 过滤规则。</p>
                            </article>
                          </body>
                        </html>
                        """,
                StandardCharsets.UTF_8
        );
        Files.writeString(
                bodyDirectory.resolve(shortHash + ".html"),
                "<html><body>短文本</body></html>",
                StandardCharsets.UTF_8
        );

        Dataset<Row> raw = readEvents(
                tempDir,
                List.of(
                        event("https://example.com/article", longHash, 180, 200, null, longHash),
                        event("https://example.com/short", shortHash, 30, 200, null, shortHash)
                )
        );
        CleanerOutputs outputs = CleaningTransforms.build(
                raw,
                CleaningTransforms.readBodyFiles(spark, bodyDirectory.toString())
        );
        Map<String, Row> clean = byUrl(outputs.cleanDocuments());
        Map<String, Row> rejected = byUrl(outputs.rejectedDocuments());

        Row article = clean.get("https://example.com/article");
        assertEquals("example.com", article.getAs("domain"));
        assertEquals("WebOne 测试文章", article.getAs("title"));
        assertEquals("jsoup", article.getAs("parser_name"));
        assertEquals("jsoup-density", article.getAs("extractor_name"));
        assertEquals("WebOne 测试文章", article.getAs("main_title"));
        assertTrue(((Long) article.getAs("main_text_length")) > 80);
        assertTrue(((Double) article.getAs("extraction_score")) > 0.0);
        assertEquals("medium", article.getAs("quality_tier"));
        assertTrue(((Double) article.getAs("quality_score")) >= 0.5);
        assertEquals(64, ((String) article.getAs("main_text_sha256")).length());
        assertTrue(((Integer) article.getAs("paragraph_count")) >= 2);
        assertTrue(((String) article.getAs("text")).contains("Java Spark Cleaner"));
        assertTrue(((String) article.getAs("main_text")).contains("Java Spark Cleaner"));
        assertFalse(((String) article.getAs("text")).contains("window.secret"));
        assertEquals("too_short_text", rejected.get("https://example.com/short").getAs("reject_reason"));
    }

    @Test
    void keepsStableRejectReasonOrderAndExactDedup(@TempDir Path tempDir) throws Exception {
        Path bodyDirectory = Files.createDirectories(tempDir.resolve("html"));
        String sharedBody = "<html><body><p>This document has enough repeated content for exact dedup testing. "
                + "Additional words keep the extracted text above the minimum threshold.</p></body></html>";
        Files.writeString(bodyDirectory.resolve("first.html"), sharedBody, StandardCharsets.UTF_8);
        Files.writeString(bodyDirectory.resolve("second.html"), sharedBody, StandardCharsets.UTF_8);

        List<Map<String, Object>> events = new ArrayList<>();
        events.add(event("https://example.com/first", "first", 150, 200, null, "same-body"));
        events.add(event("https://example.com/second", "second", 150, 200, null, "same-body"));
        events.add(event("https://example.com/forbidden", "forbidden", 0, 403, "forbidden", null));
        Dataset<Row> raw = readEvents(tempDir, events);

        CleanerOutputs outputs = CleaningTransforms.build(
                raw,
                CleaningTransforms.readBodyFiles(spark, bodyDirectory.toString())
        );
        Map<String, Row> rejected = byUrl(outputs.rejectedDocuments());

        assertEquals(1, outputs.cleanDocuments().count());
        assertEquals("duplicate_content", rejected.get("https://example.com/second").getAs("reject_reason"));
        assertEquals("forbidden", rejected.get("https://example.com/forbidden").getAs("reject_reason"));
    }

    private static Dataset<Row> readEvents(Path tempDir, List<Map<String, Object>> events) throws Exception {
        Path file = tempDir.resolve("events-" + System.nanoTime() + ".jsonl");
        StringBuilder encoded = new StringBuilder();
        for (Map<String, Object> event : events) {
            encoded.append(MAPPER.writeValueAsString(event)).append('\n');
        }
        Files.writeString(file, encoded.toString(), StandardCharsets.UTF_8);
        return spark.read().schema(RawMetadataSchema.schema()).json(file.toString());
    }

    private static Map<String, Object> event(
            String url,
            String urlHash,
            long bodyBytes,
            Integer statusCode,
            String errorType,
            String bodySha256
    ) {
        Map<String, Object> event = new HashMap<>();
        event.put("url", url);
        event.put("final_url", url);
        event.put("url_hash", urlHash);
        event.put("fetch_mode", "render");
        event.put("status_code", statusCode);
        event.put("content_type", "text/html; charset=utf-8");
        event.put("elapsed_ms", 10);
        event.put("body_path", bodyBytes > 0 ? "s3a://webone/" + urlHash + ".html" : null);
        event.put("body_sha256", bodySha256);
        event.put("body_bytes", bodyBytes);
        event.put("links", List.of());
        event.put("error_type", errorType);
        event.put("fetched_at", Instant.parse("2026-08-09T03:00:00Z").toString());
        return event;
    }

    private static Map<String, Row> byUrl(Dataset<Row> data) {
        return data.collectAsList().stream().collect(Collectors.toMap(
                row -> row.getAs("url"),
                Function.identity()
        ));
    }
}
