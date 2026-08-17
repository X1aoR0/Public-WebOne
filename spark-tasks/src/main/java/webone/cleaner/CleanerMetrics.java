package webone.cleaner;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.percentile_approx;

/** 生成每次 Cleaner 作业必须保留的结构化质量指标。 */
public final class CleanerMetrics {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private CleanerMetrics() {
    }

    public static Map<String, Object> collect(
            // 原始 metadata Dataset，也就是从 metadata JSON Source 读出来的那张表
            Dataset<Row> rawMetadata,
            //  HTML body Dataset，也就是 binaryFile Source 读出来的那张表
            Dataset<Row> rawBodies,
            // 前面清洗主流程产出的双输出
            CleanerOutputs outputs
    ) {
        Dataset<Row> clean = outputs.cleanDocuments();
        Dataset<Row> rejected = outputs.rejectedDocuments();
        long rawCount = rawMetadata.count();
        long bodyCount = rawBodies == null ? 0 : rawBodies.count();
        long cleanCount = clean.count();
        long rejectedCount = rejected.count();

        Map<String, Object> metrics = new LinkedHashMap<>();
        metrics.put("raw_metadata_count", rawCount);
        metrics.put("body_file_count", bodyCount);
        metrics.put("clean_count", cleanCount);
        metrics.put("rejected_count", rejectedCount);
        metrics.put("accounted_count", cleanCount + rejectedCount);
        // 计算clean率
        metrics.put("clean_rate", rawCount == 0 ? 0.0 : (double) cleanCount / rawCount);

        Map<String, Long> rejectReasons = new LinkedHashMap<>();
        // 存每种 reject_reason 的数量
        for (Row row : rejected.groupBy("reject_reason")
                // groupBy 后的聚合。
                .count()
                // 先按数量倒序，数量相同再按原因名字排序
                .orderBy(col("count").desc(), col("reject_reason"))
                // Action，来回来的是十来条拒绝原因统计。
                .collectAsList()) {
            rejectReasons.put(row.getAs("reject_reason"), row.getAs("count"));
        }
        metrics.put("reject_reasons", rejectReasons);

        // 统计正文长度分布
        if (cleanCount > 0) {
            // 对整张 clean 表做全局聚合，最终只会得到一行。
            Row lengths = clean.agg(
                    // 最短正文长度。
                    min("text_length").alias("min"),
                    // 近似 P50，也就是中位数
                    percentile_approx(col("text_length"), lit(0.5), lit(10_000)).alias("p50"),
                    // 近似 P95
                    percentile_approx(col("text_length"), lit(0.95), lit(10_000)).alias("p95"),
                    // 最大值
                    max("text_length").alias("max"),
                    // 平均值
                    avg("text_length").alias("mean")
            ).first();
            Map<String, Object> textLength = new LinkedHashMap<>();
            textLength.put("min", lengths.getAs("min"));
            textLength.put("p50", lengths.getAs("p50"));
            textLength.put("p95", lengths.getAs("p95"));
            textLength.put("max", lengths.getAs("max"));
            textLength.put("mean", lengths.getAs("mean"));
            metrics.put("text_length", textLength);

            Row mainLengths = clean.agg(
                    min("main_text_length").alias("min"),
                    percentile_approx(col("main_text_length"), lit(0.5), lit(10_000)).alias("p50"),
                    percentile_approx(col("main_text_length"), lit(0.95), lit(10_000)).alias("p95"),
                    max("main_text_length").alias("max"),
                    avg("main_text_length").alias("mean")
            ).first();
            Map<String, Object> mainTextLength = new LinkedHashMap<>();
            mainTextLength.put("min", mainLengths.getAs("min"));
            mainTextLength.put("p50", mainLengths.getAs("p50"));
            mainTextLength.put("p95", mainLengths.getAs("p95"));
            mainTextLength.put("max", mainLengths.getAs("max"));
            mainTextLength.put("mean", mainLengths.getAs("mean"));
            metrics.put("main_text_length", mainTextLength);

            Row quality = clean.agg(
                    min("quality_score").alias("min"),
                    percentile_approx(col("quality_score"), lit(0.5), lit(10_000)).alias("p50"),
                    percentile_approx(col("quality_score"), lit(0.95), lit(10_000)).alias("p95"),
                    max("quality_score").alias("max"),
                    avg("quality_score").alias("mean")
            ).first();
            Map<String, Object> qualityScore = new LinkedHashMap<>();
            qualityScore.put("min", quality.getAs("min"));
            qualityScore.put("p50", quality.getAs("p50"));
            qualityScore.put("p95", quality.getAs("p95"));
            qualityScore.put("max", quality.getAs("max"));
            qualityScore.put("mean", quality.getAs("mean"));
            metrics.put("quality_score", qualityScore);
        }

        Map<String, Long> pageTypes = new LinkedHashMap<>();
        for (Row row : clean.groupBy("page_type")
                .count()
                .orderBy(col("count").desc(), col("page_type"))
                .collectAsList()) {
            pageTypes.put(row.getAs("page_type"), row.getAs("count"));
        }
        metrics.put("page_types", pageTypes);

        Map<String, Long> qualityTiers = new LinkedHashMap<>();
        for (Row row : clean.groupBy("quality_tier")
                .count()
                .orderBy(col("count").desc(), col("quality_tier"))
                .collectAsList()) {
            qualityTiers.put(row.getAs("quality_tier"), row.getAs("count"));
        }
        metrics.put("quality_tiers", qualityTiers);

        Map<String, Long> qualityReasons = new LinkedHashMap<>();
        for (Row row : clean
                .selectExpr("explode(quality_reasons) as quality_reason")
                .groupBy("quality_reason")
                .count()
                .orderBy(col("count").desc(), col("quality_reason"))
                .collectAsList()) {
            qualityReasons.put(row.getAs("quality_reason"), row.getAs("count"));
        }
        metrics.put("quality_reasons", qualityReasons);

        // 统计 Top Domain
        // 按Domain分组，统计每个 domain 有多少 clean 文档，计算每个 domain 的平均正文长度
        List<Map<String, Object>> topDomains = new ArrayList<>();
        for (Row row : clean.groupBy("domain")
                .agg(
                        count(lit(1)).alias("clean_count"),
                        avg("text_length").alias("avg_text_length")
                )
                .orderBy(col("clean_count").desc(), col("domain"))
                // 只取前 20 个 domain
                .limit(20)
                .collectAsList()) {
            Map<String, Object> domain = new LinkedHashMap<>();
            domain.put("domain", row.getAs("domain"));
            domain.put("clean_count", row.getAs("clean_count"));
            domain.put("avg_text_length", row.getAs("avg_text_length"));
            topDomains.add(domain);
        }
        metrics.put("top_domains", topDomains);
        return metrics;
    }

    public static void write(
            SparkSession spark,
            Map<String, Object> metrics,
            String outputPath
    ) {
        final String encoded;
        try {
            encoded = OBJECT_MAPPER.writeValueAsString(metrics);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("cannot serialize cleaner metrics", exception);
        }
        spark.createDataset(List.of(encoded), Encoders.STRING())
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .text(outputPath);
    }
}
