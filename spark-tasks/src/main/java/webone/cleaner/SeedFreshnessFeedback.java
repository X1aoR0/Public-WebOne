package webone.cleaner;

/** Kafka payload consumed by policy_controller.apply_seed_freshness. */
public record SeedFreshnessFeedback(
        String eventId,
        String urlHash,
        String normalizedUrl,
        String domain,
        double fetchedAt,
        int linkCount,
        int newLinkCount,
        int removedLinkCount,
        int stableLinkCount,
        String linkSetHash,
        long windowEndMs
) {
}
