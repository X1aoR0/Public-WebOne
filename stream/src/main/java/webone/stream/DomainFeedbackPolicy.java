package webone.stream;

/**
 * 根据连续 domain 窗口生成 Shadow Feedback，不直接修改 Frontier 调度状态。
 */
public final class DomainFeedbackPolicy {
    static final long MIN_SAMPLE_COUNT = 20;

    private DomainFeedbackPolicy() {
    }

    public static Evaluation evaluate(
            DomainQualityAggregate metrics,
            FeedbackState previousState
    ) {
        FeedbackState previous = previousState == null ? FeedbackState.initial() : previousState;
        WindowAssessment assessment = assess(metrics);
        int consecutiveBadWindows = previous.consecutiveBadWindows();
        int consecutiveHealthyWindows = previous.consecutiveHealthyWindows();

        String healthState;
        double multiplier;

        // 样本不足时不更新连续窗口状态，也不主动改变倍率。
        if (metrics.getTotalCount() < MIN_SAMPLE_COUNT) {
            healthState = "insufficient_data";
            multiplier = previous.multiplier();
        } else if (assessment.bad()) {
            consecutiveBadWindows++;
            consecutiveHealthyWindows = 0;
            if (consecutiveBadWindows >= 2) {
                healthState = "unhealthy";
                multiplier = 0.1;
            } else {
                healthState = "degraded";
                multiplier = 0.5;
            }
        } else {
            consecutiveBadWindows = 0;
            consecutiveHealthyWindows++;
            healthState = "healthy";
            multiplier = 1.0;
        }

        FeedbackState nextState = new FeedbackState(
                consecutiveBadWindows,
                consecutiveHealthyWindows,
                multiplier,
                metrics.getWindowEnd()
        );
        DomainFeedback feedback = new DomainFeedback(
                metrics.getDomain(),
                healthState,
                multiplier,
                assessment.reason(),
                metrics.getTotalCount(),
                consecutiveBadWindows,
                consecutiveHealthyWindows,
                metrics.getWindowEnd(),
                metrics
        );
        return new Evaluation(feedback, nextState);
    }

    static WindowAssessment assess(DomainQualityAggregate metrics) {
        if (metrics.getTotalCount() < MIN_SAMPLE_COUNT) {
            return new WindowAssessment(false, "insufficient_data");
        }
        if (metrics.rateLimitedRate() >= 0.2) {
            return new WindowAssessment(true, "high_429_rate");
        }
        if (metrics.forbiddenRate() >= 0.2) {
            return new WindowAssessment(true, "high_403_rate");
        }
        if (metrics.timeoutRate() >= 0.2) {
            return new WindowAssessment(true, "high_timeout_rate");
        }
        if (metrics.serverErrorRate() >= 0.2) {
            return new WindowAssessment(true, "high_5xx_rate");
        }
        if (metrics.successRate() < 0.7) {
            return new WindowAssessment(true, "low_success_rate");
        }
        return new WindowAssessment(false, "healthy");
    }

    // 保存同一 domain 的上一轮窗口状态，用于判断连续异常和恢复。
    public static final class FeedbackState {
        private int consecutiveBadWindows;
        private int consecutiveHealthyWindows;
        private double multiplier;
        private long sourceWindowEndMs;

        public FeedbackState() {
            this(0, 0, 1.0, 0);
        }

        public FeedbackState(
                int consecutiveBadWindows,
                int consecutiveHealthyWindows,
                double multiplier,
                long sourceWindowEndMs
        ) {
            this.consecutiveBadWindows = consecutiveBadWindows;
            this.consecutiveHealthyWindows = consecutiveHealthyWindows;
            this.multiplier = multiplier;
            this.sourceWindowEndMs = sourceWindowEndMs;
        }

        public static FeedbackState initial() {
            return new FeedbackState(0, 0, 1.0, 0);
        }

        public int consecutiveBadWindows() {
            return consecutiveBadWindows;
        }

        public int consecutiveHealthyWindows() {
            return consecutiveHealthyWindows;
        }

        public double multiplier() {
            return multiplier;
        }

        public long sourceWindowEndMs() {
            return sourceWindowEndMs;
        }

        public int getConsecutiveBadWindows() {
            return consecutiveBadWindows;
        }

        public void setConsecutiveBadWindows(int consecutiveBadWindows) {
            this.consecutiveBadWindows = consecutiveBadWindows;
        }

        public int getConsecutiveHealthyWindows() {
            return consecutiveHealthyWindows;
        }

        public void setConsecutiveHealthyWindows(int consecutiveHealthyWindows) {
            this.consecutiveHealthyWindows = consecutiveHealthyWindows;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public long getSourceWindowEndMs() {
            return sourceWindowEndMs;
        }

        public void setSourceWindowEndMs(long sourceWindowEndMs) {
            this.sourceWindowEndMs = sourceWindowEndMs;
        }

    }

    public record Evaluation(DomainFeedback feedback, FeedbackState nextState) {
    }

    record WindowAssessment(boolean bad, String reason) {
    }
}
