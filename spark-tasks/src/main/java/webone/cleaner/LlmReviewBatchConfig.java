package webone.cleaner;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Runtime config for the LLM review Spark batch job. */
public record LlmReviewBatchConfig(
        String reviewInput,
        String output,
        String outputFormat,
        String master,
        String appName,
        int shufflePartitions,
        boolean domainQualityEnabled,
        String feedbackKafkaBootstrap,
        String domainQualityTopic,
        long feedbackWindowStartMs,
        long feedbackWindowEndMs
) {
    static final String DEFAULT_FORMAT = "parquet";
    static final String DEFAULT_MASTER = "local[*]";
    static final String DEFAULT_APP_NAME = "webone-llm-review-batch";
    static final int DEFAULT_SHUFFLE_PARTITIONS = 16;
    static final String DEFAULT_DOMAIN_QUALITY_TOPIC = "domain_feedback";
    private static final Pattern REVIEW_HOUR_PATTERN =
            Pattern.compile("(?:^|/)date=(\\d{4}-\\d{2}-\\d{2})/hour=(\\d{2})(?:/|$)");

    public LlmReviewBatchConfig {
        requireNonBlank(reviewInput, "review-input");
        requireNonBlank(output, "output");
        if (!"parquet".equals(outputFormat) && !"json".equals(outputFormat)) {
            throw new IllegalArgumentException("output-format must be parquet or json: " + outputFormat);
        }
        requireNonBlank(master, "master");
        requireNonBlank(appName, "app-name");
        if (shufflePartitions <= 0) {
            throw new IllegalArgumentException("shuffle-partitions must be greater than zero");
        }
        if (domainQualityEnabled) {
            requireNonBlank(feedbackKafkaBootstrap, "feedback-kafka-bootstrap");
            requireNonBlank(domainQualityTopic, "domain-quality-topic");
            if (feedbackWindowStartMs < 0) {
                throw new IllegalArgumentException("feedback-window-start-ms must not be negative");
            }
            if (feedbackWindowEndMs <= 0) {
                throw new IllegalArgumentException("feedback-window-end-ms must be greater than zero");
            }
            if (feedbackWindowEndMs <= feedbackWindowStartMs) {
                throw new IllegalArgumentException("feedback-window-end-ms must be greater than feedback-window-start-ms");
            }
        }
    }

    public static LlmReviewBatchConfig fromArgs(String[] args) {
        return fromArgs(args, System.getenv());
    }

    static LlmReviewBatchConfig fromArgs(String[] args, Map<String, String> env) {
        Map<String, String> values = parseArgs(args);
        String reviewInput = required(
                resolve(values, env, "review-input", "WEBONE_LLM_REVIEW_INPUT", null),
                "review-input"
        );
        boolean domainQualityEnabled = parseBoolean(resolve(
                values,
                env,
                "domain-quality-enabled",
                "WEBONE_LLM_REVIEW_DOMAIN_QUALITY_ENABLED",
                "true"
        ));
        long[] feedbackWindow = resolveFeedbackWindow(values, env, reviewInput, domainQualityEnabled);
        return new LlmReviewBatchConfig(
                reviewInput,
                required(resolve(values, env, "output", "WEBONE_LLM_REVIEW_OUTPUT", null), "output"),
                resolve(values, env, "output-format", "WEBONE_LLM_REVIEW_OUTPUT_FORMAT", DEFAULT_FORMAT),
                resolve(values, env, "master", "WEBONE_CLEANER_MASTER", DEFAULT_MASTER),
                resolve(values, env, "app-name", "WEBONE_LLM_REVIEW_APP_NAME", DEFAULT_APP_NAME),
                parsePositiveInt(resolve(values, env, "shuffle-partitions", "WEBONE_CLEANER_SHUFFLE_PARTITIONS",
                        Integer.toString(DEFAULT_SHUFFLE_PARTITIONS)), "shuffle-partitions"),
                domainQualityEnabled,
                resolveFeedbackKafkaBootstrap(values, env),
                resolve(values, env, "domain-quality-topic",
                        "WEBONE_CLEANER_DOMAIN_QUALITY_TOPIC", DEFAULT_DOMAIN_QUALITY_TOPIC),
                feedbackWindow[0],
                feedbackWindow[1]
        );
    }

    private static long[] resolveFeedbackWindow(
            Map<String, String> values,
            Map<String, String> env,
            String reviewInput,
            boolean domainQualityEnabled
    ) {
        String explicitEnd = resolve(
                values,
                env,
                "feedback-window-end-ms",
                "WEBONE_CLEANER_FEEDBACK_WINDOW_END_MS",
                null
        );
        if (explicitEnd != null) {
            long end = parsePositiveLong(explicitEnd, "feedback-window-end-ms");
            return new long[]{Math.max(0L, end - 3_600_000L), end};
        }
        Matcher matcher = REVIEW_HOUR_PATTERN.matcher(reviewInput);
        if (matcher.find()) {
            LocalDate date = LocalDate.parse(matcher.group(1));
            int hour = Integer.parseInt(matcher.group(2));
            long start = date.atTime(hour, 0).toInstant(ZoneOffset.UTC).toEpochMilli();
            return new long[]{start, start + 3_600_000L};
        }
        if (domainQualityEnabled) {
            throw new IllegalArgumentException(
                    "review-input must contain date=YYYY-MM-DD/hour=HH when domain quality feedback is enabled"
            );
        }
        return new long[]{0L, 1L};
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> values = new HashMap<>();
        for (int index = 0; index < args.length; index++) {
            String argument = args[index];
            if (!argument.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + argument);
            }
            String keyValue = argument.substring(2);
            int separator = keyValue.indexOf('=');
            if (separator >= 0) {
                values.put(keyValue.substring(0, separator), keyValue.substring(separator + 1));
                continue;
            }
            if (index + 1 >= args.length || args[index + 1].startsWith("--")) {
                throw new IllegalArgumentException("missing value for argument: " + argument);
            }
            values.put(keyValue, args[++index]);
        }
        return values;
    }

    private static String resolveFeedbackKafkaBootstrap(Map<String, String> values, Map<String, String> env) {
        return resolve(values, env, "feedback-kafka-bootstrap", "WEBONE_CLEANER_FEEDBACK_KAFKA_BOOTSTRAP", "");
    }

    private static String resolve(
            Map<String, String> args,
            Map<String, String> env,
            String argument,
            String environment,
            String defaultValue
    ) {
        String argumentValue = args.get(argument);
        if (argumentValue != null && !argumentValue.isBlank()) {
            return argumentValue;
        }
        String environmentValue = env == null ? null : env.get(environment);
        if (environmentValue != null && !environmentValue.isBlank()) {
            return environmentValue;
        }
        return defaultValue;
    }

    private static int parsePositiveInt(String raw, String name) {
        try {
            int value = Integer.parseInt(raw);
            if (value <= 0) {
                throw new IllegalArgumentException(name + " must be greater than zero");
            }
            return value;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be an integer: " + raw, exception);
        }
    }

    private static long parsePositiveLong(String raw, String name) {
        try {
            long value = Long.parseLong(raw);
            if (value <= 0) {
                throw new IllegalArgumentException(name + " must be greater than zero");
            }
            return value;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be a long: " + raw, exception);
        }
    }

    private static boolean parseBoolean(String raw) {
        return "true".equalsIgnoreCase(raw) || "1".equals(raw) || "yes".equalsIgnoreCase(raw);
    }

    private static String required(String value, String name) {
        requireNonBlank(value, name);
        return value;
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
