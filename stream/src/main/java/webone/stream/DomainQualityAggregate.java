package webone.stream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 一个 domain 在窗口内的抓取质量聚合结果。
 */
public final class DomainQualityAggregate {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    private String domain;
    private long windowSeconds;
    private long windowStart;
    private long windowEnd;

    private long totalCount;
    private long successCount;
    private long timeoutCount;
    private long forbiddenCount;
    private long rateLimitedCount;
    private long http4xxCount;
    private long http5xxCount;
    private long latencySumMs;
    private long maxLatencyMs;
    private long updatedAt;

    public DomainQualityAggregate(String domain, long windowSeconds, long windowStart, long windowEnd) {
        this.domain = Objects.requireNonNullElse(domain, "");
        this.windowSeconds = Math.max(windowSeconds, 0);
        this.windowStart = Math.max(windowStart, 0);
        this.windowEnd = Math.max(windowEnd, 0);
        this.updatedAt = this.windowEnd;
    }

    public DomainQualityAggregate add(CrawlResultEvent event) {
        if (!domain.isEmpty() && !domain.equals(event.getDomain())) {
            throw new IllegalArgumentException("event domain does not match aggregate domain");
        }
        String aggregateDomain = domain.isEmpty() ? event.getDomain() : domain;
        long latency = event.getElapsedMs();

        domain = aggregateDomain;
        totalCount++;
        successCount += event.isSuccessfulFetch() ? 1 : 0;
        timeoutCount += event.isTimeout() ? 1 : 0;
        forbiddenCount += Integer.valueOf(403).equals(event.getStatusCode()) ? 1 : 0;
        rateLimitedCount += Integer.valueOf(429).equals(event.getStatusCode()) ? 1 : 0;
        http4xxCount += event.isHttp4xx() ? 1 : 0;
        http5xxCount += event.isHttp5xx() ? 1 : 0;
        latencySumMs += latency;
        maxLatencyMs = Math.max(maxLatencyMs, latency);
        updatedAt = Math.max(updatedAt, event.getFetchedAt());
        return this;
    }

    public double successRate() {
        return ratio(successCount, totalCount);
    }

    public double timeoutRate() {
        return ratio(timeoutCount, totalCount);
    }

    public double forbiddenRate() {
        return ratio(forbiddenCount, totalCount);
    }

    public double rateLimitedRate() {
        return ratio(rateLimitedCount, totalCount);
    }

    public double serverErrorRate() {
        return ratio(http5xxCount, totalCount);
    }

    public double averageLatencyMs() {
        return totalCount == 0 ? 0.0 : (double) latencySumMs / totalCount;
    }

    public String toJson() throws JsonProcessingException {
        return OBJECT_MAPPER.writeValueAsString(toMap());
    }

    public Map<String, Object> toMap() {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("domain", domain);
        value.put("window_seconds", windowSeconds);
        value.put("window_start", windowStart);
        value.put("window_end", windowEnd);
        value.put("total_count", totalCount);
        value.put("success_count", successCount);
        value.put("timeout_count", timeoutCount);
        value.put("403_count", forbiddenCount);
        value.put("429_count", rateLimitedCount);
        value.put("other_4xx_count", other4xxCount());
        value.put("5xx_count", http5xxCount);
        value.put("avg_latency_ms", averageLatencyMs());
        value.put("max_latency_ms", maxLatencyMs);
        value.put("success_rate", successRate());
        value.put("forbidden_rate", forbiddenRate());
        value.put("rate_limited_rate", rateLimitedRate());
        value.put("timeout_rate", timeoutRate());
        return value;
    }

    public String getDomain() {
        return domain;
    }

    public long getWindowSeconds() {
        return windowSeconds;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public long getTotalCount() {
        return totalCount;
    }

    public long getSuccessCount() {
        return successCount;
    }

    public long getTimeoutCount() {
        return timeoutCount;
    }

    public long getForbiddenCount() {
        return forbiddenCount;
    }

    public long getRateLimitedCount() {
        return rateLimitedCount;
    }

    public long getHttp4xxCount() {
        return http4xxCount;
    }

    public long getHttp5xxCount() {
        return http5xxCount;
    }

    public long getOther4xxCount() {
        return other4xxCount();
    }

    public long getMaxLatencyMs() {
        return maxLatencyMs;
    }

    public long getUpdatedAt() {
        return updatedAt;
    }

    private static double ratio(long count, long total) {
        if (total == 0) {
            return 0.0;
        }
        return (double) count / total;
    }

    private long other4xxCount() {
        return Math.max(http4xxCount - forbiddenCount - rateLimitedCount, 0);
    }
}
