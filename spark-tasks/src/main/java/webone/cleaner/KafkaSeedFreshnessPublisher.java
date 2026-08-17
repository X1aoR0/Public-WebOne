package webone.cleaner;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/** Kafka publisher for cleaner_seed_freshness events. */
public final class KafkaSeedFreshnessPublisher implements SeedFreshnessPublisher {
    private final KafkaJsonPublisher<SeedFreshnessFeedback> publisher;

    public KafkaSeedFreshnessPublisher(String bootstrapServers, String topic) {
        this.publisher = new KafkaJsonPublisher<>(
                bootstrapServers,
                topic,
                "webone-cleaner-seed-freshness"
        );
    }

    @Override
    public void publish(SeedFreshnessFeedback feedback)
            throws ExecutionException, InterruptedException, com.fasterxml.jackson.core.JsonProcessingException {
        publisher.publish(feedback.domain(), feedback);
    }

    @Override
    public void close() {
        publisher.close();
    }

    static Map<String, Object> toPayloadMap(SeedFreshnessFeedback feedback) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("event_id", feedback.eventId());
        payload.put("url_hash", feedback.urlHash());
        payload.put("normalized_url", feedback.normalizedUrl());
        payload.put("domain", feedback.domain());
        payload.put("fetched_at", feedback.fetchedAt());
        payload.put("link_count", feedback.linkCount());
        payload.put("new_link_count", feedback.newLinkCount());
        payload.put("removed_link_count", feedback.removedLinkCount());
        payload.put("stable_link_count", feedback.stableLinkCount());
        payload.put("link_set_hash", feedback.linkSetHash());
        payload.put("window_end_ms", feedback.windowEndMs());
        return payload;
    }

}
