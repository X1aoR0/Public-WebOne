package webone.cleaner;

import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.length;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.percentile_approx;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.to_date;
import static org.apache.spark.sql.functions.when;

/** Spark batch job over cleaner-service silver/llm_review records. */
public final class LlmReviewBatchJob {
    private LlmReviewBatchJob() {
    }

    public static void main(String[] args) {
        LlmReviewBatchConfig config = LlmReviewBatchConfig.fromArgs(args);
        SparkSession spark = createSparkSession(config);
        try {
            run(config, spark);
        } finally {
            spark.stop();
        }
    }

    public static SparkSession createSparkSession(LlmReviewBatchConfig config) {
        return SparkSession.builder()
                .appName(config.appName())
                .master(config.master())
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", config.shufflePartitions())
                .getOrCreate();
    }

    public static void run(LlmReviewBatchConfig config, SparkSession spark) {
        Dataset<Row> reviews = readReviews(spark, config.reviewInput());
        Dataset<Row> clean = acceptedDocuments(reviews).cache();
        Dataset<Row> rejected = rejectedDocuments(reviews).cache();

        writeOutput(clean, appendPath(config.output(), "clean_documents"), config.outputFormat());
        writeOutput(rejected, appendPath(config.output(), "rejected_documents"), config.outputFormat());
        CleanerTopDocuments.write(clean, appendPath(config.output(), "top_documents"));
        CleanerMetrics.write(spark, collectMetrics(reviews, clean, rejected), appendPath(config.output(), "metrics"));

        if (config.domainQualityEnabled()) {
            runDomainQualityFeedback(config, reviews);
        }
        System.out.printf(
                "llm_clean_documents=%s%nllm_rejected_documents=%s%nllm_top_documents=%s%nllm_metrics=%s%n",
                appendPath(config.output(), "clean_documents"),
                appendPath(config.output(), "rejected_documents"),
                appendPath(config.output(), "top_documents"),
                appendPath(config.output(), "metrics")
        );
    }

    public static Dataset<Row> readReviews(SparkSession spark, String inputPath) {
        return spark.read()
                .option("recursiveFileLookup", "true")
                .schema(LlmReviewSchema.schema())
                .json(inputPath);
    }

    public static Dataset<Row> acceptedDocuments(Dataset<Row> reviews) {
        Dataset<Row> accepted = reviews
                .filter(col("decision").equalTo("accept"))
                .filter(col("training_text").isNotNull())
                .filter(length(col("training_text")).gt(0));
        return accepted.select(
                col("url"),
                col("final_url"),
                col("url_hash"),
                col("domain"),
                lit(200).alias("status_code"),
                lit("text/plain").alias("content_type"),
                col("body_path"),
                col("body_sha256"),
                length(col("training_text")).cast("long").alias("body_bytes"),
                coalesce(col("title_hint"), lit("")).alias("title"),
                col("training_text").alias("text"),
                length(col("training_text")).cast("long").alias("text_length"),
                col("page_type"),
                coalesce(col("title_hint"), lit("")).alias("main_title"),
                col("training_text").alias("main_text"),
                length(col("training_text")).cast("long").alias("main_text_length"),
                lit("cleaner-service-llm").alias("extractor_name"),
                col("prompt_version").alias("extractor_version"),
                col("confidence").alias("extraction_score"),
                sha2(col("training_text"), 256).alias("main_text_sha256"),
                lit(0).alias("paragraph_count"),
                length(col("training_text")).cast("double").alias("avg_paragraph_length"),
                lit(0).alias("link_count"),
                lit(0.0).alias("link_text_ratio"),
                lit(0.0).alias("duplicate_line_ratio"),
                lit(0.0).alias("control_char_ratio"),
                lit(0.0).alias("replacement_char_ratio"),
                lit(0.0).alias("punctuation_ratio"),
                lit(0.0).alias("cjk_ratio"),
                lit(0.0).alias("digit_ratio"),
                lit(0.0).alias("boilerplate_score"),
                col("score").cast("double").divide(lit(100.0)).alias("quality_score"),
                qualityTierExpression().alias("quality_tier"),
                org.apache.spark.sql.functions.array(col("reason")).alias("quality_reasons"),
                lit("deepseek").alias("parser_name"),
                col("model").alias("parser_version"),
                lit(null).cast("string").alias("parse_error"),
                org.apache.spark.sql.functions.array()
                        .cast("array<string>")
                        .alias("links"),
                coalesce(col("fetched_at"), col("reviewed_at")).alias("fetched_at"),
                to_date(coalesce(col("fetched_at"), col("reviewed_at"))).alias("fetched_date")
        );
    }

    public static Dataset<Row> rejectedDocuments(Dataset<Row> reviews) {
        return reviews
                .filter(col("decision").notEqual("accept").or(col("training_text").isNull()))
                .select(
                        col("url"),
                        col("final_url"),
                        col("url_hash"),
                        col("domain"),
                        lit(null).cast("int").alias("status_code"),
                        lit("application/json").alias("content_type"),
                        col("body_path"),
                        col("body_sha256"),
                        length(coalesce(col("prepared_text"), lit(""))).cast("long").alias("body_bytes"),
                        lit(false).alias("body_found"),
                        length(coalesce(col("prepared_text"), lit(""))).cast("long").alias("text_length"),
                        lit("cleaner-service-llm").alias("parser_name"),
                        col("model").alias("parser_version"),
                        lit(null).cast("string").alias("parse_error"),
                        col("page_type").alias("error_type"),
                        col("reason").alias("reject_reason"),
                        coalesce(col("fetched_at"), col("reviewed_at")).alias("fetched_at"),
                        to_date(coalesce(col("fetched_at"), col("reviewed_at"))).alias("fetched_date")
                );
    }

    static Map<String, Object> collectMetrics(Dataset<Row> reviews, Dataset<Row> clean, Dataset<Row> rejected) {
        long reviewCount = reviews.count();
        long cleanCount = clean.count();
        long rejectedCount = rejected.count();
        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("source", "llm_review");
        metrics.put("review_count", reviewCount);
        metrics.put("clean_count", cleanCount);
        metrics.put("rejected_count", rejectedCount);
        metrics.put("accept_rate", reviewCount == 0 ? 0.0 : (double) cleanCount / reviewCount);
        if (reviewCount > 0) {
            Row scores = reviews.agg(
                    min("score").alias("min"),
                    percentile_approx(col("score"), lit(0.5), lit(10_000)).alias("p50"),
                    percentile_approx(col("score"), lit(0.95), lit(10_000)).alias("p95"),
                    max("score").alias("max"),
                    avg("score").alias("mean")
            ).first();
            Map<String, Object> score = new LinkedHashMap<>();
            score.put("min", scores.getAs("min"));
            score.put("p50", scores.getAs("p50"));
            score.put("p95", scores.getAs("p95"));
            score.put("max", scores.getAs("max"));
            score.put("mean", scores.getAs("mean"));
            metrics.put("llm_score", score);
        }
        metrics.put("page_types", countsBy(reviews, "page_type"));
        metrics.put("decisions", countsBy(reviews, "decision"));
        metrics.put("models", countsBy(reviews, "model"));
        return metrics;
    }

    private static Map<String, Long> countsBy(Dataset<Row> dataset, String column) {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (Row row : dataset.groupBy(column)
                .agg(count(lit(1)).alias("count"))
                .orderBy(col("count").desc(), col(column))
                .collectAsList()) {
            Object key = row.getAs(column);
            counts.put(key == null ? "unknown" : key.toString(), row.getAs("count"));
        }
        return counts;
    }

    private static org.apache.spark.sql.Column qualityTierExpression() {
        return when(col("score").geq(80), "high")
                .when(col("score").geq(60), "medium")
                .otherwise("low");
    }

    private static void runDomainQualityFeedback(
            LlmReviewBatchConfig config,
            Dataset<Row> reviews
    ) {
        try (KafkaJsonPublisher<LlmDomainQualityFeedback> publisher = new KafkaJsonPublisher<>(
                config.feedbackKafkaBootstrap(),
                config.domainQualityTopic(),
                "webone-llm-review-domain-quality"
        )) {
            LlmDomainQualityFeedbackProcessor.DomainQualitySummary summary =
                    new LlmDomainQualityFeedbackProcessor(publisher)
                            .process(
                                    reviews,
                                    config.feedbackWindowStartMs(),
                                    config.feedbackWindowEndMs()
                            );
            System.out.printf(
                    "llm_domain_quality_window_start_ms=%d%n"
                            + "llm_domain_quality_window_end_ms=%d%n"
                            + "llm_domain_quality_domains=%d%n"
                            + "llm_domain_quality_published=%d%n",
                    config.feedbackWindowStartMs(),
                    config.feedbackWindowEndMs(),
                    summary.domainsChecked(),
                    summary.publishedFeedback()
            );
        } catch (Exception exception) {
            throw new IllegalStateException("failed to publish llm domain quality feedback", exception);
        }
    }

    private static void writeOutput(Dataset<Row> data, String path, String format) {
        DataFrameWriter<Row> writer = data.write().mode(SaveMode.Overwrite);
        if ("json".equals(format)) {
            writer.json(path);
            return;
        }
        writer.parquet(path);
    }

    static String appendPath(String root, String child) {
        return root.endsWith("/") ? root + child : root + "/" + child;
    }
}
