package webone.cleaner;

/** Minimal Cleaner domain feedback consumed by Policy Controller domain_feedback handler. */
public record DomainQualityFeedback(
        String eventId,
        String domain,
        long windowStartMs,
        long windowEndMs,
        double cleanRate,
        double duplicateRate,
        double failureRate,
        double suggestedQpsMultiplier,
        String source
) {
}
