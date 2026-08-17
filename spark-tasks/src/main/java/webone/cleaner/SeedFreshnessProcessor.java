package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

/** Applies seed link diffs for clean documents that are registered seeds. */
public final class SeedFreshnessProcessor {
    private final SeedFreshnessStateStore store;
    private final SeedFreshnessPublisher publisher;

    public SeedFreshnessProcessor(SeedFreshnessStateStore store, SeedFreshnessPublisher publisher) {
        this.store = store;
        this.publisher = publisher;
    }

    public SeedFreshnessSummary process(Dataset<Row> cleanDocuments, long windowEndMs) throws Exception {
        long checked = 0;
        long seedMatches = 0;
        long published = 0;
        long skippedStale = 0;

        List<Row> rows = cleanDocuments
                .select("url_hash", "url", "domain", "links", "fetched_at")
                .collectAsList();
        for (Row row : rows) {
            checked++;
            String urlHash = row.getAs("url_hash");
            if (urlHash == null || urlHash.isBlank()) {
                continue;
            }
            var seed = store.findSeed(urlHash);
            if (seed.isEmpty()) {
                continue;
            }
            seedMatches++;
            var previous = store.findSnapshot(urlHash);
            // 幂等保护，如果 snapshot 已经存在，而且它的 lastWindowEndMs 比当前窗口还新或相等，说明当前批次不是新数据。
            if (previous.isPresent() && windowEndMs <= previous.get().lastWindowEndMs()) {
                skippedStale++;
                continue;
            }
            List<String> links = toStringList(row.getAs("links"));
            double fetchedAt = fetchedAtSeconds(row.getAs("fetched_at"));

            SeedFreshnessFeedback feedback = SeedFreshnessCalculator.buildFeedback(
                    seed.get().urlHash(),
                    seed.get().normalizedUrl(),
                    seed.get().domain(),
                    fetchedAt,
                    windowEndMs,
                    links,
                    previous.orElse(null)
            );
            publisher.publish(feedback);
            store.upsertSnapshot(SeedFreshnessCalculator.snapshotFromFeedback(feedback, links));
            published++;
        }
        store.commit();
        return new SeedFreshnessSummary(checked, seedMatches, published, skippedStale);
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

    public record SeedFreshnessSummary(
            long checkedDocuments,
            long seedMatches,
            long publishedFeedback,
            long skippedStale
    ) {
    }
}
