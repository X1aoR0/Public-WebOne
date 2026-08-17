package webone.stream;

import java.io.IOException;

/**
 * crawl_results JSON 消息解析器。
 */
public final class CrawlResultEventParser {
    private CrawlResultEventParser() {
    }

    public static CrawlResultEvent parse(String json) {
        try {
            return CrawlResultEvent.fromJson(json);
        } catch (IOException exc) {
            throw new InvalidCrawlResultEventException("invalid crawl result event json", exc);
        }
    }

    public static CrawlResultEvent parseOrNull(String json) {
        try {
            return CrawlResultEvent.fromJson(json);
        } catch (IOException exc) {
            return null;
        }
    }

    public static final class InvalidCrawlResultEventException extends RuntimeException {
        public InvalidCrawlResultEventException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
