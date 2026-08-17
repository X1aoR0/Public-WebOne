package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

/** Publishes high-link clean pages as candidate seeds for Policy Controller. */
public final class SeedCandidateProcessor {
    private final FeedbackPublisher<SeedCandidateFeedback> publisher;

    public SeedCandidateProcessor(FeedbackPublisher<SeedCandidateFeedback> publisher) {
        this.publisher = publisher;
    }

    public SeedCandidateSummary process(Dataset<Row> cleanDocuments, int minLinkCount, long windowEndMs)
            throws Exception {
        long checked = 0;
        long published = 0;
        List<SeedCandidateFeedback> feedback = new ArrayList<>();
        for (Row row : cleanDocuments
                .select("url_hash", "url", "domain", "links", "fetched_at")
                .collectAsList()) {
            checked++;
            String urlHash = stringValue(row.getAs("url_hash"));
            String url = LinkNormalizer.normalizeUrl(stringValue(row.getAs("url")));
            String domain = stringValue(row.getAs("domain"));
            List<String> links = LinkNormalizer.normalizeLinks(toStringList(row.getAs("links")));
            if (urlHash.isBlank() || url.isBlank() || domain.isBlank() || links.size() < minLinkCount) {
                continue;
            }
            SeedCandidateFeedback item = new SeedCandidateFeedback(
                    "cleaner-seed-candidate:" + urlHash + ":" + windowEndMs,
                    urlHash,
                    url,
                    domain,
                    fetchedAtSeconds(row.getAs("fetched_at")),
                    links.size(),
                    windowEndMs,
                    "cleaner"
            );
            publisher.publish(item.domain(), item);
            feedback.add(item);
            published++;
        }
        return new SeedCandidateSummary(checked, published, feedback);
    }

    private static double fetchedAtSeconds(Object value) {
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant().toEpochMilli() / 1000.0;
        }
        if (value instanceof java.util.Date date) {
            return date.toInstant().toEpochMilli() / 1000.0;
        }
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        return System.currentTimeMillis() / 1000.0;
    }

    private static List<String> toStringList(Object value) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof Iterable<?> iterable) {
            List<String> values = new ArrayList<>();
            for (Object item : iterable) {
                if (item != null) {
                    values.add(item.toString());
                }
            }
            return values;
        }
        if (value instanceof scala.collection.Iterable<?> iterable) {
            List<String> values = new ArrayList<>();
            scala.collection.Iterator<?> iterator = iterable.iterator();
            while (iterator.hasNext()) {
                Object item = iterator.next();
                if (item != null) {
                    values.add(item.toString());
                }
            }
            return values;
        }
        return List.of(value.toString());
    }

    private static String stringValue(Object value) {
        return value == null ? "" : value.toString();
    }

    public record SeedCandidateSummary(
            long checkedDocuments,
            long publishedFeedback,
            List<SeedCandidateFeedback> feedback
    ) {
    }
}
