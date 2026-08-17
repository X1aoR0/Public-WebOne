package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class SeedFreshnessProcessorTest {
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        System.setProperty("spark.testing", "true");
        spark = SparkSession.builder()
                .appName("webone-seed-freshness-tests")
                .master("local[1]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");
    }

    @AfterAll
    static void stopSpark() {
        if (spark != null) {
            spark.stop();
        }
    }

    @Test
    void publishesFeedbackOnlyForRegisteredSeedsAndUpdatesSnapshot() throws Exception {
        InMemoryStore store = new InMemoryStore();
        store.seeds.put("seed-hash", new SeedFreshnessStore.SeedIdentity(
                "seed-hash",
                "https://example.com/news",
                "example.com"
        ));
        store.snapshots.put("seed-hash", new SeedLinkSnapshot(
                "seed-hash",
                "https://example.com/news",
                "example.com",
                "old",
                2,
                List.of("https://example.com/a", "https://example.com/b"),
                1000.0,
                1000L,
                1000.0
        ));
        RecordingPublisher publisher = new RecordingPublisher();

        SeedFreshnessProcessor.SeedFreshnessSummary summary = new SeedFreshnessProcessor(store, publisher)
                .process(cleanDocuments(), 2000L);

        assertEquals(2, summary.checkedDocuments());
        assertEquals(1, summary.seedMatches());
        assertEquals(1, summary.publishedFeedback());
        assertEquals(0, summary.skippedStale());
        SeedFreshnessFeedback feedback = publisher.feedback.get(0);
        assertEquals("seed-hash", feedback.urlHash());
        assertEquals(1, feedback.newLinkCount());
        assertEquals(1, feedback.removedLinkCount());
        assertEquals(1, feedback.stableLinkCount());
        assertEquals(2, store.snapshots.get("seed-hash").linkCount());
        assertEquals(2000L, store.snapshots.get("seed-hash").lastWindowEndMs());
        assertEquals(1, store.commits);
    }

    @Test
    void skipsStaleWindowWithoutPublishing() throws Exception {
        InMemoryStore store = new InMemoryStore();
        store.seeds.put("seed-hash", new SeedFreshnessStore.SeedIdentity(
                "seed-hash",
                "https://example.com/news",
                "example.com"
        ));
        store.snapshots.put("seed-hash", new SeedLinkSnapshot(
                "seed-hash",
                "https://example.com/news",
                "example.com",
                "old",
                1,
                List.of("https://example.com/a"),
                1000.0,
                3000L,
                1000.0
        ));
        RecordingPublisher publisher = new RecordingPublisher();

        SeedFreshnessProcessor.SeedFreshnessSummary summary = new SeedFreshnessProcessor(store, publisher)
                .process(cleanDocuments(), 2000L);

        assertEquals(1, summary.seedMatches());
        assertEquals(0, summary.publishedFeedback());
        assertEquals(1, summary.skippedStale());
        assertEquals(List.of(), publisher.feedback);
    }

    private static Dataset<Row> cleanDocuments() {
        StructType schema = new StructType()
                .add("url_hash", DataTypes.StringType)
                .add("url", DataTypes.StringType)
                .add("domain", DataTypes.StringType)
                .add("links", DataTypes.createArrayType(DataTypes.StringType))
                .add("fetched_at", DataTypes.TimestampType);
        List<Row> rows = List.of(
                RowFactory.create(
                        "seed-hash",
                        "https://example.com/news",
                        "example.com",
                        List.of("https://example.com/b", "https://example.com/c?utm_source=x"),
                        Timestamp.from(Instant.parse("2026-08-09T03:00:00Z"))
                ),
                RowFactory.create(
                        "other-hash",
                        "https://other.example.com",
                        "other.example.com",
                        List.of("https://other.example.com/a"),
                        Timestamp.from(Instant.parse("2026-08-09T03:00:00Z"))
                )
        );
        return spark.createDataFrame(rows, schema);
    }

    private static final class InMemoryStore implements SeedFreshnessStateStore {
        private final Map<String, SeedFreshnessStore.SeedIdentity> seeds = new HashMap<>();
        private final Map<String, SeedLinkSnapshot> snapshots = new HashMap<>();
        private int commits;

        @Override
        public Optional<SeedFreshnessStore.SeedIdentity> findSeed(String urlHash) {
            return Optional.ofNullable(seeds.get(urlHash));
        }

        @Override
        public Optional<SeedLinkSnapshot> findSnapshot(String urlHash) {
            return Optional.ofNullable(snapshots.get(urlHash));
        }

        @Override
        public void upsertSnapshot(SeedLinkSnapshot snapshot) {
            snapshots.put(snapshot.urlHash(), snapshot);
        }

        @Override
        public void commit() {
            commits++;
        }
    }

    private static final class RecordingPublisher implements SeedFreshnessPublisher {
        private final List<SeedFreshnessFeedback> feedback = new ArrayList<>();

        @Override
        public void publish(SeedFreshnessFeedback item) {
            feedback.add(item);
        }
    }
}
