package webone.cleaner;

/** Output sink for seed freshness feedback payloads. */
@FunctionalInterface
public interface SeedFreshnessPublisher extends AutoCloseable {
    void publish(SeedFreshnessFeedback feedback) throws Exception;

    @Override
    default void close() throws Exception {
    }
}
