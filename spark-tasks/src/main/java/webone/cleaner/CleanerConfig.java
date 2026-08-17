package webone.cleaner;

import java.util.HashMap;
import java.util.Map;

/**
 * Cleaner 作业运行参数。
 *
 * <p>路径保持普通字符串，确保本地路径、file:// 和 s3a:// 都不会被错误改写。</p>
 */
public record CleanerConfig(
        String metadataInput,
        String bodyInput,
        String output,
        String outputFormat,
        String master,
        String appName,
        int shufflePartitions,
        boolean seedFreshnessEnabled,
        String seedFreshnessJdbcUrl,
        String seedFreshnessMysqlUser,
        String seedFreshnessMysqlPassword,
        String feedbackKafkaBootstrap,
        String seedFreshnessTopic,
        boolean domainQualityEnabled,
        String domainQualityTopic,
        boolean seedCandidateEnabled,
        String seedCandidateTopic,
        int seedCandidateMinLinkCount,
        long feedbackWindowEndMs
) {
    static final String DEFAULT_FORMAT = "parquet";
    static final String DEFAULT_MASTER = "local[*]";
    static final String DEFAULT_APP_NAME = "webone-cleaner";
    static final int DEFAULT_SHUFFLE_PARTITIONS = 16;
    static final String DEFAULT_SEED_FRESHNESS_TOPIC = "cleaner_seed_freshness";
    static final String DEFAULT_DOMAIN_QUALITY_TOPIC = "domain_feedback";
    static final String DEFAULT_SEED_CANDIDATE_TOPIC = "cleaner_seed_candidate";
    static final int DEFAULT_SEED_CANDIDATE_MIN_LINK_COUNT = 50;

    public CleanerConfig {
        requireNonBlank(metadataInput, "metadata-input");
        requireNonBlank(output, "output");
        if (!"parquet".equals(outputFormat) && !"json".equals(outputFormat)) {
            throw new IllegalArgumentException("output-format must be parquet or json: " + outputFormat);
        }
        requireNonBlank(master, "master");
        requireNonBlank(appName, "app-name");
        if (shufflePartitions <= 0) {
            throw new IllegalArgumentException("shuffle-partitions must be greater than zero");
        }
        if (seedFreshnessEnabled) {
            requireNonBlank(seedFreshnessJdbcUrl, "seed-freshness-jdbc-url");
            requireNonBlank(seedFreshnessMysqlUser, "seed-freshness-mysql-user");
            requireNonBlank(seedFreshnessTopic, "seed-freshness-topic");
        }
        if (domainQualityEnabled) {
            requireNonBlank(domainQualityTopic, "domain-quality-topic");
        }
        if (seedCandidateEnabled) {
            requireNonBlank(seedCandidateTopic, "seed-candidate-topic");
            if (seedCandidateMinLinkCount <= 0) {
                throw new IllegalArgumentException("seed-candidate-min-link-count must be greater than zero");
            }
        }
        if (seedFreshnessEnabled || domainQualityEnabled || seedCandidateEnabled) {
            requireNonBlank(feedbackKafkaBootstrap, "feedback-kafka-bootstrap");
            if (feedbackWindowEndMs <= 0) {
                throw new IllegalArgumentException("feedback-window-end-ms must be greater than zero");
            }
        }
    }

    public boolean hasBodyInput() {
        return bodyInput != null && !bodyInput.isBlank();
    }

    public static CleanerConfig fromArgs(String[] args) {
        return fromArgs(args, System.getenv());
    }

    static CleanerConfig fromArgs(String[] args, Map<String, String> env) {
        Map<String, String> values = parseArgs(args);
        return new CleanerConfig(
                required(resolve(values, env, "metadata-input", "WEBONE_CLEANER_METADATA_INPUT", null),
                        "metadata-input"),
                emptyToNull(resolve(values, env, "body-input", "WEBONE_CLEANER_BODY_INPUT", null)),
                required(resolve(values, env, "output", "WEBONE_CLEANER_OUTPUT", null), "output"),
                resolve(values, env, "output-format", "WEBONE_CLEANER_OUTPUT_FORMAT", DEFAULT_FORMAT),
                resolve(values, env, "master", "WEBONE_CLEANER_MASTER", DEFAULT_MASTER),
                resolve(values, env, "app-name", "WEBONE_CLEANER_APP_NAME", DEFAULT_APP_NAME),
                parsePositiveInt(
                        resolve(values, env, "shuffle-partitions", "WEBONE_CLEANER_SHUFFLE_PARTITIONS",
                                Integer.toString(DEFAULT_SHUFFLE_PARTITIONS)),
                        "shuffle-partitions"),
                parseBoolean(resolve(values, env, "seed-freshness-enabled",
                        "WEBONE_CLEANER_SEED_FRESHNESS_ENABLED", "false")),
                emptyToNull(resolve(values, env, "seed-freshness-jdbc-url",
                        "WEBONE_CLEANER_SEED_FRESHNESS_JDBC_URL", null)),
                resolve(values, env, "seed-freshness-mysql-user",
                        "WEBONE_CLEANER_SEED_FRESHNESS_MYSQL_USER", ""),
                resolve(values, env, "seed-freshness-mysql-password",
                        "WEBONE_CLEANER_SEED_FRESHNESS_MYSQL_PASSWORD", ""),
                resolveFeedbackKafkaBootstrap(values, env),
                resolve(values, env, "seed-freshness-topic",
                        "WEBONE_CLEANER_SEED_FRESHNESS_TOPIC", DEFAULT_SEED_FRESHNESS_TOPIC),
                parseBoolean(resolve(values, env, "domain-quality-enabled",
                        "WEBONE_CLEANER_DOMAIN_QUALITY_ENABLED", "false")),
                resolve(values, env, "domain-quality-topic",
                        "WEBONE_CLEANER_DOMAIN_QUALITY_TOPIC", DEFAULT_DOMAIN_QUALITY_TOPIC),
                parseBoolean(resolve(values, env, "seed-candidate-enabled",
                        "WEBONE_CLEANER_SEED_CANDIDATE_ENABLED", "false")),
                resolve(values, env, "seed-candidate-topic",
                        "WEBONE_CLEANER_SEED_CANDIDATE_TOPIC", DEFAULT_SEED_CANDIDATE_TOPIC),
                parsePositiveInt(resolve(values, env, "seed-candidate-min-link-count",
                        "WEBONE_CLEANER_SEED_CANDIDATE_MIN_LINK_COUNT",
                        Integer.toString(DEFAULT_SEED_CANDIDATE_MIN_LINK_COUNT)),
                        "seed-candidate-min-link-count"),
                parsePositiveLong(
                        resolve(values, env, "feedback-window-end-ms",
                                "WEBONE_CLEANER_FEEDBACK_WINDOW_END_MS",
                                Long.toString(System.currentTimeMillis())),
                        "feedback-window-end-ms")
        );
    }

    private static String resolveFeedbackKafkaBootstrap(Map<String, String> values, Map<String, String> env) {
        String shared = resolve(values, env, "feedback-kafka-bootstrap",
                "WEBONE_CLEANER_FEEDBACK_KAFKA_BOOTSTRAP", null);
        if (shared != null && !shared.isBlank()) {
            return shared;
        }
        return resolve(values, env, "seed-freshness-kafka-bootstrap",
                "WEBONE_CLEANER_SEED_FRESHNESS_KAFKA_BOOTSTRAP", "");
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
            throw new IllegalArgumentException(name + " must be an integer: " + raw, exception);
        }
    }

    private static boolean parseBoolean(String raw) {
        if ("true".equalsIgnoreCase(raw) || "1".equals(raw)) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw) || "0".equals(raw)) {
            return false;
        }
        throw new IllegalArgumentException("boolean value must be true or false: " + raw);
    }

    private static String required(String value, String name) {
        requireNonBlank(value, name);
        return value;
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must be non-empty");
        }
    }

    private static String emptyToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }
}
