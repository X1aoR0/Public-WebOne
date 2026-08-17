package webone.stream;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * WebOne 实时抓取质量反馈作业入口。
 *
 * <p>消费 crawl_results topic，按 domain 聚合窗口事实，生成 Shadow Feedback JSON，
 * 并写入 domain_feedback topic，由 Policy Controller 消费后写入 Redis。</p>
 */
public final class CrawlQualityJob {
    static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    static final String DEFAULT_TOPIC = "crawl_results";
    static final String DEFAULT_FEEDBACK_TOPIC = "domain_feedback";
    static final String DEFAULT_GROUP_ID = "webone-stream-local";
    static final String DEFAULT_SINK = "kafka";
    static final long DEFAULT_WINDOW_SECONDS = 300;
    static final long DEFAULT_WATERMARK_OUT_OF_ORDERNESS_SECONDS = 60;
    static final int DEFAULT_PARALLELISM = 1;
    static final int DEFAULT_HEALTH_PORT = 18081;

    private CrawlQualityJob() {
    }

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgs(args);
        HealthServer healthServer = HealthServer.start(config.healthPort());
        Runtime.getRuntime().addShutdownHook(new Thread(healthServer::close, "webone-stream-health-shutdown"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 反馈是低频控制信号，默认单并行度：
        // 1) 避免多并行度下空闲 Kafka 分区/子任务把 keyed window 的 watermark 卡在 -inf，窗口永不触发；
        // 2) 单 broker + 低吞吐场景下 1 并行度足够。
        env.setParallelism(config.parallelism());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.topic())
                .setGroupId(config.groupId())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        WatermarkStrategy<CrawlResultEvent> watermarkStrategy = WatermarkStrategy
                .<CrawlResultEvent>forBoundedOutOfOrderness(
                        Duration.ofSeconds(config.watermarkOutOfOrdernessSeconds())
                )
                .withTimestampAssigner((event, timestamp) -> event.getFetchedAt())
                // 某个并行子任务长时间无数据时标记为空闲，避免它拖住下游 watermark。
                .withIdleness(Duration.ofSeconds(config.watermarkOutOfOrdernessSeconds()));

        DataStream<String> feedback = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "crawl-results-source")
                .map(CrawlResultEventParser::parseOrNull)
                .name("parse-crawl-result-event")
                .filter(Objects::nonNull)
                .name("drop-invalid-crawl-result-events")
                .assignTimestampsAndWatermarks(watermarkStrategy)
                .name("assign-event-time-watermarks")
                .keyBy(CrawlResultEvent::getDomain)
                .window(TumblingEventTimeWindows.of(Time.seconds(config.windowSeconds())))
                .process(new DomainQualityWindowFunction(config.windowSeconds()))
                .name("evaluate-domain-feedback");

        // 6. 输出反馈：默认写 Kafka domain_feedback，由 Policy Controller 消费后写入 Redis；
        //    print 模式仅用于本地调试。
        if (config.isKafkaSink()) {
            feedback.sinkTo(buildFeedbackSink(config)).name("domain-feedback-kafka-sink");
        } else {
            feedback.print().name("print-domain-feedback-json");
        }

        env.execute("WebOne Crawl Quality Job");
    }

    /**
     * 构造写 domain_feedback topic 的 KafkaSink。
     *
     * <p>key 使用 domain，保证同一 domain 的反馈落在同一分区、按顺序被 Frontier 消费；
     * Frontier 侧仍以 source_window_end_ms 做幂等，防止重放覆盖新窗口。</p>
     */
    static KafkaSink<String> buildFeedbackSink(JobConfig config) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<String>builder()
                                .setTopic(config.feedbackTopic())
                                .setKeySerializationSchema(new DomainKeySerializationSchema())
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                // 反馈是低频控制信号，at-least-once 足够；下游按窗口时间幂等。
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    record JobConfig(
            String bootstrapServers,
            String topic,
            String feedbackTopic,
            String groupId,
            String sink,
            long windowSeconds,
            long watermarkOutOfOrdernessSeconds,
            int parallelism,
            int healthPort
    ) {
        boolean isKafkaSink() {
            return "kafka".equals(sink);
        }

        static JobConfig fromArgs(String[] args) {
            return fromArgs(args, System.getenv());
        }

        // 优先级: 命令行 --arg > 环境变量 WEBONE_* > 默认值。容器化用环境变量注入。
        static JobConfig fromArgs(String[] args, Map<String, String> env) {
            Map<String, String> values = parseArgs(args);
            return new JobConfig(
                    resolve(values, env, "bootstrap-servers", "WEBONE_KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP_SERVERS),
                    resolve(values, env, "topic", "WEBONE_CRAWL_RESULTS_TOPIC", DEFAULT_TOPIC),
                    resolve(values, env, "feedback-topic", "WEBONE_DOMAIN_FEEDBACK_TOPIC", DEFAULT_FEEDBACK_TOPIC),
                    resolve(values, env, "group-id", "WEBONE_STREAM_GROUP_ID", DEFAULT_GROUP_ID),
                    parseSink(resolve(values, env, "sink", "WEBONE_STREAM_SINK", DEFAULT_SINK)),
                    parsePositiveLong(
                            resolve(values, env, "window-seconds", "WEBONE_STREAM_WINDOW_SECONDS",
                                    Long.toString(DEFAULT_WINDOW_SECONDS)),
                            "window-seconds"),
                    parsePositiveLong(
                            resolve(values, env, "watermark-out-of-orderness-seconds",
                                    "WEBONE_STREAM_WATERMARK_OUT_OF_ORDERNESS_SECONDS",
                                    Long.toString(DEFAULT_WATERMARK_OUT_OF_ORDERNESS_SECONDS)),
                            "watermark-out-of-orderness-seconds"),
                    (int) parsePositiveLong(
                            resolve(values, env, "parallelism", "WEBONE_STREAM_PARALLELISM",
                                    Integer.toString(DEFAULT_PARALLELISM)),
                            "parallelism"),
                    (int) parsePositiveLong(
                            resolve(values, env, "health-port", "WEBONE_STREAM_HEALTH_PORT",
                                    Integer.toString(DEFAULT_HEALTH_PORT)),
                            "health-port")
            );
        }
    }

    // 命令行优先,其次环境变量,最后默认值;空字符串按未设置处理。
    private static String resolve(
            Map<String, String> args,
            Map<String, String> env,
            String argKey,
            String envKey,
            String defaultValue
    ) {
        String fromArg = args.get(argKey);
        if (fromArg != null && !fromArg.isBlank()) {
            return fromArg;
        }
        String fromEnv = env == null ? null : env.get(envKey);
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv;
        }
        return defaultValue;
    }

    private static String parseSink(String raw) {
        if (!"kafka".equals(raw) && !"print".equals(raw)) {
            throw new IllegalArgumentException("sink must be kafka or print: " + raw);
        }
        return raw;
    }

    private static long parsePositiveLong(String raw, String name) {
        long value;
        try {
            value = Long.parseLong(raw);
        } catch (NumberFormatException exc) {
            throw new IllegalArgumentException(name + " must be a positive integer: " + raw, exc);
        }
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be a positive integer: " + raw);
        }
        return value;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> values = new HashMap<>();
        for (int index = 0; index < args.length; index++) {
            String arg = args[index];
            if (!arg.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + arg);
            }

            String keyValue = arg.substring(2);
            int separator = keyValue.indexOf('=');
            if (separator >= 0) {
                values.put(keyValue.substring(0, separator), keyValue.substring(separator + 1));
                continue;
            }

            if (index + 1 >= args.length || args[index + 1].startsWith("--")) {
                throw new IllegalArgumentException("missing value for argument: " + arg);
            }
            values.put(keyValue, args[++index]);
        }
        return values;
    }
}
