package webone.stream;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Flink 根据 domain 窗口事实生成的 Shadow Feedback 建议。
 * 该事件只描述建议，由 Policy Controller 消费后决定是否写入 Frontier 策略。
 */
public final class DomainFeedback {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final String domain;
    private final String healthState;
    private final double suggestedQpsMultiplier;
    private final String reason;
    private final long sampleCount;
    private final int consecutiveBadWindows;
    private final int consecutiveHealthyWindows;
    private final long sourceWindowEndMs;
    private final DomainQualityAggregate metrics;

    public DomainFeedback(
            String domain,
            String healthState,
            double suggestedQpsMultiplier,
            String reason,
            long sampleCount,
            int consecutiveBadWindows,
            int consecutiveHealthyWindows,
            long sourceWindowEndMs,
            DomainQualityAggregate metrics
    ) {
        this.domain = Objects.requireNonNullElse(domain, "");
        this.healthState = Objects.requireNonNullElse(healthState, "healthy");
        this.suggestedQpsMultiplier = Math.max(0.0, Math.min(suggestedQpsMultiplier, 1.0));
        this.reason = Objects.requireNonNullElse(reason, "healthy");
        this.sampleCount = Math.max(sampleCount, 0);
        this.consecutiveBadWindows = Math.max(consecutiveBadWindows, 0);
        this.consecutiveHealthyWindows = Math.max(consecutiveHealthyWindows, 0);
        this.sourceWindowEndMs = Math.max(sourceWindowEndMs, 0);
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public String toJson() throws JsonProcessingException {
        return OBJECT_MAPPER.writeValueAsString(toMap());
    }

    public Map<String, Object> toMap() {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("domain", domain);
        value.put("health_state", healthState);
        value.put("suggested_qps_multiplier", suggestedQpsMultiplier);
        value.put("reason", reason);
        value.put("sample_count", sampleCount);
        value.put("consecutive_bad_windows", consecutiveBadWindows);
        value.put("consecutive_healthy_windows", consecutiveHealthyWindows);
        value.put("source_window_end_ms", sourceWindowEndMs);
        value.put("metrics", metrics.toMap());
        return value;
    }

    public String getHealthState() {
        return healthState;
    }

    public double getSuggestedQpsMultiplier() {
        return suggestedQpsMultiplier;
    }

    public String getReason() {
        return reason;
    }

    public int getConsecutiveBadWindows() {
        return consecutiveBadWindows;
    }

    public int getConsecutiveHealthyWindows() {
        return consecutiveHealthyWindows;
    }

}
