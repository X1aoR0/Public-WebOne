package webone.cleaner;

/** Candidate seed discovered from high-link clean pages. */
public record SeedCandidateFeedback(
        String eventId,
        String urlHash,
        String normalizedUrl,
        String domain,
        double fetchedAt,
        int linkCount,
        long windowEndMs,
        String source
) {
}
