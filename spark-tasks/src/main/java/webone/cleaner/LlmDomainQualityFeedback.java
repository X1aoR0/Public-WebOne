package webone.cleaner;

/** Hourly LLM-review quality signal used to adjust a domain's long-term base QPS. */
public record LlmDomainQualityFeedback(
        String eventId,
        String feedbackType,
        String domain,
        long windowStartMs,
        long windowEndMs,
        long sampledReviewCount,
        long acceptedCount,
        long rejectedCount,
        double trainingYieldRate,
        double qualityFactor,
        String source
) {
}
