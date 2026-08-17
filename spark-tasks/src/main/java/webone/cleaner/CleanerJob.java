package webone.cleaner;

import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.util.Map;

/** Java Spark Cleaner 作业入口。 */
public final class CleanerJob {
    private CleanerJob() {
    }

    public static void main(String[] args) {
        CleanerConfig config = CleanerConfig.fromArgs(args);
        SparkSession spark = createSparkSession(config);
        try {
            run(config, spark);
        } finally {
            spark.stop();
        }
    }

    public static void run(CleanerConfig config, SparkSession spark) {
        Dataset<Row> metadata = readRawMetadata(spark, config.metadataInput());
        Dataset<Row> bodies = config.hasBodyInput()
                ? CleaningTransforms.readBodyFiles(spark, config.bodyInput())
                : null;
        CleanerOutputs outputs = CleaningTransforms.build(metadata, bodies);
        // 同一批数据会同时写结果和统计，cache 避免每个 action 重新解析全部 HTML。
        outputs.cleanDocuments().cache();
        outputs.rejectedDocuments().cache();

        writeOutput(
                outputs.cleanDocuments(),
                appendPath(config.output(), "clean_documents"),
                config.outputFormat()
        );
        writeOutput(
                outputs.rejectedDocuments(),
                appendPath(config.output(), "rejected_documents"),
                config.outputFormat()
        );
        CleanerTopDocuments.write(
                outputs.cleanDocuments(),
                appendPath(config.output(), "top_documents")
        );

        Map<String, Object> metrics = CleanerMetrics.collect(metadata, bodies, outputs);
        CleanerMetrics.write(
                spark,
                metrics,
                appendPath(config.output(), "metrics")
        );
        if (config.domainQualityEnabled()) {
            runDomainQualityFeedback(config, outputs.cleanDocuments(), outputs.rejectedDocuments());
        }
        if (config.seedCandidateEnabled()) {
            runSeedCandidateFeedback(config, outputs.cleanDocuments());
        }

        if (config.seedFreshnessEnabled()) {
            runSeedFreshnessFeedback(config, outputs.cleanDocuments());
        }
        System.out.printf(
                "clean_documents=%s%nrejected_documents=%s%ntop_documents=%s%nmetrics=%s%n",
                appendPath(config.output(), "clean_documents"),
                appendPath(config.output(), "rejected_documents"),
                appendPath(config.output(), "top_documents"),
                appendPath(config.output(), "metrics")
        );
    }

    private static void runSeedFreshnessFeedback(CleanerConfig config, Dataset<Row> cleanDocuments) {
        try (
                SeedFreshnessStore store = SeedFreshnessStore.connect(
                        config.seedFreshnessJdbcUrl(),
                        config.seedFreshnessMysqlUser(),
                        config.seedFreshnessMysqlPassword()
                );
                KafkaSeedFreshnessPublisher publisher = new KafkaSeedFreshnessPublisher(
                        config.feedbackKafkaBootstrap(),
                        config.seedFreshnessTopic()
                )
        ) {
            store.initializeSchema();
            SeedFreshnessProcessor.SeedFreshnessSummary summary = new SeedFreshnessProcessor(store, publisher)
                    .process(cleanDocuments, config.feedbackWindowEndMs());
            System.out.printf(
                    "seed_freshness_checked=%d%nseed_freshness_matches=%d%n"
                            + "seed_freshness_published=%d%nseed_freshness_skipped_stale=%d%n",
                    summary.checkedDocuments(),
                    summary.seedMatches(),
                    summary.publishedFeedback(),
                    summary.skippedStale()
            );
        } catch (Exception exception) {
            throw new IllegalStateException("failed to publish seed freshness feedback", exception);
        }
    }

    private static void runDomainQualityFeedback(
            CleanerConfig config,
            Dataset<Row> cleanDocuments,
            Dataset<Row> rejectedDocuments
    ) {
        try (KafkaJsonPublisher<DomainQualityFeedback> publisher = new KafkaJsonPublisher<>(
                config.feedbackKafkaBootstrap(),
                config.domainQualityTopic(),
                "webone-cleaner-domain-quality"
        )) {
            long windowStartMs = Math.max(0L, config.feedbackWindowEndMs() - 1L);
            DomainQualityFeedbackProcessor.DomainQualitySummary summary =
                    new DomainQualityFeedbackProcessor(publisher)
                            .process(cleanDocuments, rejectedDocuments, windowStartMs,
                                    config.feedbackWindowEndMs());
            System.out.printf(
                    "domain_quality_domains=%d%ndomain_quality_published=%d%n",
                    summary.domainsChecked(),
                    summary.publishedFeedback()
            );
        } catch (Exception exception) {
            throw new IllegalStateException("failed to publish domain quality feedback", exception);
        }
    }

    private static void runSeedCandidateFeedback(CleanerConfig config, Dataset<Row> cleanDocuments) {
        try (KafkaJsonPublisher<SeedCandidateFeedback> publisher = new KafkaJsonPublisher<>(
                config.feedbackKafkaBootstrap(),
                config.seedCandidateTopic(),
                "webone-cleaner-seed-candidate"
        )) {
            SeedCandidateProcessor.SeedCandidateSummary summary = new SeedCandidateProcessor(publisher)
                    .process(cleanDocuments, config.seedCandidateMinLinkCount(), config.feedbackWindowEndMs());
            System.out.printf(
                    "seed_candidate_checked=%d%nseed_candidate_published=%d%n",
                    summary.checkedDocuments(),
                    summary.publishedFeedback()
            );
        } catch (Exception exception) {
            throw new IllegalStateException("failed to publish seed candidate feedback", exception);
        }
    }

    public static SparkSession createSparkSession(CleanerConfig config) {
        return SparkSession.builder()
                .appName(config.appName())
                .master(config.master())
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", config.shufflePartitions())
                .getOrCreate();
    }

    public static Dataset<Row> readRawMetadata(SparkSession spark, String inputPath) {
        return spark.read()
                .option("recursiveFileLookup", "true")
                .schema(RawMetadataSchema.schema())
                .json(inputPath);
    }

    private static void writeOutput(Dataset<Row> data, String path, String format) {
        DataFrameWriter<Row> writer = data.write().mode(SaveMode.Overwrite);
        if ("json".equals(format)) {
            writer.json(path);
            return;
        }
        writer.parquet(path);
    }

    static String appendPath(String root, String child) {
        return root.endsWith("/") ? root + child : root + "/" + child;
    }
}
