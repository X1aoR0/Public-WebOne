package webone.cleaner;

import java.util.List;

/** Last known normalized link set for a seed URL. */
public record SeedLinkSnapshot(
        String urlHash,
        String normalizedUrl,
        String domain,
        String linkSetHash,
        int linkCount,
        List<String> links,
        double lastFetchedAt,
        long lastWindowEndMs,
        double updatedAt
) {
}
