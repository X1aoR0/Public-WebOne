package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;

/** Aggregates sampled LLM reviews into one long-term quality signal per domain. */
public final class LlmDomainQualityFeedbackProcessor {
    static final long MIN_SAMPLE_COUNT = 20;

    private final FeedbackPublisher<LlmDomainQualityFeedback> publisher;

    public LlmDomainQualityFeedbackProcessor(FeedbackPublisher<LlmDomainQualityFeedback> publisher) {
        this.publisher = publisher;
    }

    public DomainQualitySummary process(
            Dataset<Row> reviews,
            long windowStartMs,
            long windowEndMs
    ) throws Exception {
        List<LlmDomainQualityFeedback> feedback = new ArrayList<>();
        long checked = 0;
        long published = 0;
        for (Row row : reviews
                .filter(col("domain").isNotNull().and(col("domain").notEqual("")))
                .groupBy("domain")
                .agg(
                        count(lit(1)).alias("sampled_review_count"),
                        sum(when(col("decision").equalTo("accept"), 1).otherwise(0)).alias("accepted_count")
                )
                .collectAsList()) {
            checked++;
            String domain = row.getAs("domain");
            long sampledReviewCount = numberValue(row.getAs("sampled_review_count"));
            long acceptedCount = numberValue(row.getAs("accepted_count"));
            LlmDomainQualityFeedback item = buildFeedback(
                    domain,
                    sampledReviewCount,
                    acceptedCount,
                    windowStartMs,
                    windowEndMs
            );
            feedback.add(item);
            if (sampledReviewCount < MIN_SAMPLE_COUNT) {
                continue;
            }
            publisher.publish(domain, item);
            published++;
        }
        return new DomainQualitySummary(checked, published, feedback);
    }

    static LlmDomainQualityFeedback buildFeedback(
            String domain,
            long sampledReviewCount,
            long acceptedCount,
            long windowStartMs,
            long windowEndMs
    ) {
        long rejectedCount = Math.max(0, sampledReviewCount - acceptedCount);
        double trainingYieldRate = sampledReviewCount <= 0
                ? 0.0
                : (double) acceptedCount / sampledReviewCount;
        double qualityFactor = qualityFactor(trainingYieldRate);
        return new LlmDomainQualityFeedback(
                "cleaner-domain:" + domain + ":" + windowEndMs,
                "quality_base_qps",
                domain,
                windowStartMs,
                windowEndMs,
                sampledReviewCount,
                acceptedCount,
                rejectedCount,
                round(trainingYieldRate),
                qualityFactor,
                "cleaner"
        );
    }

    static double qualityFactor(double trainingYieldRate) {
        if (trainingYieldRate >= 0.70) {
            return 1.0;
        }
        if (trainingYieldRate >= 0.40) {
            return 0.5;
        }
        if (trainingYieldRate >= 0.20) {
            return 0.25;
        }
        return 0.1;
    }

    private static long numberValue(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    private static double round(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }

    public record DomainQualitySummary(
            long domainsChecked,
            long publishedFeedback,
            List<LlmDomainQualityFeedback> feedback
    ) {
    }
}
