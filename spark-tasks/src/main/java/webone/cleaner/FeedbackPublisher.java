package webone.cleaner;

/** Generic feedback sink used by Cleaner optional feedback tasks. */
@FunctionalInterface
public interface FeedbackPublisher<T> extends AutoCloseable {
    void publish(String key, T feedback) throws Exception;

    @Override
    default void close() throws Exception {
    }
}
