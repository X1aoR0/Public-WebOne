package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;

/** Aggregates Cleaner output by domain and publishes low-frequency domain quality feedback. */
public final class DomainQualityFeedbackProcessor {
    private final FeedbackPublisher<DomainQualityFeedback> publisher;

    public DomainQualityFeedbackProcessor(FeedbackPublisher<DomainQualityFeedback> publisher) {
        this.publisher = publisher;
    }

    public DomainQualitySummary process(
            Dataset<Row> cleanDocuments,
            Dataset<Row> rejectedDocuments,
            long windowStartMs,
            long windowEndMs
    ) throws Exception {
        Map<String, DomainCounts> counts = new LinkedHashMap<>();
        for (Row row : cleanDocuments.groupBy("domain")
                .agg(count(lit(1)).alias("clean_count"))
                .collectAsList()) {
            String domain = stringValue(row.getAs("domain"));
            if (!domain.isBlank()) {
                counts.computeIfAbsent(domain, ignored -> new DomainCounts()).clean = longValue(row.getAs("clean_count"));
            }
        }
        for (Row row : rejectedDocuments.groupBy("domain", "reject_reason")
                .agg(count(lit(1)).alias("count"))
                .collectAsList()) {
            String domain = stringValue(row.getAs("domain"));
            if (domain.isBlank()) {
                continue;
            }
            DomainCounts item = counts.computeIfAbsent(domain, ignored -> new DomainCounts());
            long value = longValue(row.getAs("count"));
            item.rejected += value;
            String reason = stringValue(row.getAs("reject_reason"));
            if ("duplicate_content".equals(reason) || "duplicate_url".equals(reason)) {
                item.duplicates += value;
            }
        }

        long published = 0;
        List<DomainQualityFeedback> feedback = new ArrayList<>();
        for (Map.Entry<String, DomainCounts> entry : counts.entrySet()) {
            DomainQualityFeedback item = buildFeedback(entry.getKey(), entry.getValue(), windowStartMs, windowEndMs);
            feedback.add(item);
            publisher.publish(item.domain(), item);
            published++;
        }
        return new DomainQualitySummary(counts.size(), published, feedback);
    }

    static DomainQualityFeedback buildFeedback(
            String domain,
            DomainCounts counts,
            long windowStartMs,
            long windowEndMs
    ) {
        long raw = counts.clean + counts.rejected;
        double cleanRate = raw <= 0 ? 0.0 : (double) counts.clean / raw;
        double duplicateRate = raw <= 0 ? 0.0 : (double) counts.duplicates / raw;
        double failureRate = raw <= 0 ? 0.0 : (double) Math.max(0, counts.rejected - counts.duplicates) / raw;
        double multiplier = suggestedMultiplier(cleanRate, duplicateRate, failureRate);
        return new DomainQualityFeedback(
                "cleaner-domain:" + domain + ":" + windowEndMs,
                domain,
                windowStartMs,
                windowEndMs,
                round(cleanRate),
                round(duplicateRate),
                round(failureRate),
                multiplier,
                "cleaner"
        );
    }

    private static double suggestedMultiplier(double cleanRate, double duplicateRate, double failureRate) {
        if (failureRate >= 0.70 || cleanRate < 0.15) {
            return 0.5;
        }
        if (failureRate >= 0.40 || duplicateRate >= 0.40 || cleanRate < 0.30) {
            return 0.8;
        }
        if (cleanRate >= 0.70 && duplicateRate <= 0.10 && failureRate <= 0.20) {
            return 1.5;
        }
        if (cleanRate >= 0.50 && duplicateRate <= 0.20 && failureRate <= 0.35) {
            return 1.2;
        }
        return 1.0;
    }

    private static double round(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }

    private static String stringValue(Object value) {
        return value == null ? "" : value.toString();
    }

    private static long longValue(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    static final class DomainCounts {
        long clean;
        long rejected;
        long duplicates;
    }

    public record DomainQualitySummary(
            long domainsChecked,
            long publishedFeedback,
            List<DomainQualityFeedback> feedback
    ) {
    }
}
