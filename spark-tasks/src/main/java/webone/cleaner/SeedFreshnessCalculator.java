package webone.cleaner;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Computes link-set diffs and builds seed freshness feedback events. */
public final class SeedFreshnessCalculator {
    private SeedFreshnessCalculator() {
    }

    public static SeedFreshnessFeedback buildFeedback(
            String urlHash,
            String normalizedUrl,
            String domain,
            double fetchedAt,
            long windowEndMs,
            List<String> currentLinks,
            SeedLinkSnapshot previous
    ) {
        // 归一化当前的links
        List<String> normalizedLinks = LinkNormalizer.normalizeLinks(currentLinks);
        // 只要是计算3个值
        //   new_link_count     = 1   // D
        //   removed_link_count = 1   // A
        //   stable_link_count  = 2   // B, C
        //   link_count         = 3   // B, C, D
        LinkDelta delta = diff(normalizedLinks, previous == null ? List.of() : previous.links());
        String linkSetHash = linkSetHash(normalizedLinks);
        return new SeedFreshnessFeedback(
                "cleaner-seed-freshness:" + urlHash + ":" + windowEndMs,
                urlHash,
                normalizedUrl,
                domain,
                fetchedAt,
                normalizedLinks.size(),
                delta.newCount(),
                delta.removedCount(),
                delta.stableCount(),
                linkSetHash,
                windowEndMs
        );
    }

    public static SeedLinkSnapshot snapshotFromFeedback(SeedFreshnessFeedback feedback, List<String> currentLinks) {
        List<String> normalizedLinks = LinkNormalizer.normalizeLinks(currentLinks);
        double updatedAt = System.currentTimeMillis() / 1000.0;
        return new SeedLinkSnapshot(
                feedback.urlHash(),
                feedback.normalizedUrl(),
                feedback.domain(),
                feedback.linkSetHash(),
                normalizedLinks.size(),
                normalizedLinks,
                feedback.fetchedAt(),
                feedback.windowEndMs(),
                updatedAt
        );
    }

    static LinkDelta diff(List<String> currentLinks, List<String> previousLinks) {
        Set<String> current = new HashSet<>(currentLinks);
        Set<String> previous = new HashSet<>(previousLinks);
        int stable = 0;
        for (String link : current) {
            if (previous.contains(link)) {
                stable++;
            }
        }
        int newCount = Math.max(0, current.size() - stable);
        int removedCount = Math.max(0, previous.size() - stable);
        return new LinkDelta(newCount, removedCount, stable);
    }

    public static String linkSetHash(List<String> normalizedLinks) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String link : normalizedLinks) {
                digest.update(link.getBytes(StandardCharsets.UTF_8));
                digest.update((byte) '\n');
            }
            byte[] encoded = digest.digest();
            StringBuilder builder = new StringBuilder(encoded.length * 2);
            for (byte item : encoded) {
                builder.append(String.format("%02x", item));
            }
            return builder.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is not available", exception);
        }
    }

    record LinkDelta(int newCount, int removedCount, int stableCount) {
    }
}
