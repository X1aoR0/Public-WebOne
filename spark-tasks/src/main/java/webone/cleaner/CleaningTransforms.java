package webone.cleaner;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF5;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.callUDF;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.input_file_name;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.lower;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.regexp_extract;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.sha2;
import static org.apache.spark.sql.functions.to_date;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.when;

/** Spark SQL 清洗、拒绝打标和确定性去重。 */
public final class CleaningTransforms {
    private static final String BASIC_TEXT_UDF = "webone_parse_basic_text";
    private static final String QUALITY_FEATURES_UDF = "webone_quality_features";

    private CleaningTransforms() {
    }
    // 清洗的主流程
    public static CleanerOutputs build(
            Dataset<Row> rawMetadata,
            Dataset<Row> rawBodies
    ) {
        // 先处理空值、URL、domain、hash、日期等公共字段
        Dataset<Row> prepared = standardizeRawEvents(rawMetadata);
        //  有 HTML 输入时，正文是否存在、解析是否成功、正文长度都参与过滤；没有 HTML 时只做 metadata 层清洗。
        boolean requireText = rawBodies != null;
        prepared = requireText
                ? attachBasicText(prepared, rawBodies)
                : ensureTextColumns(prepared);
        // 为每一行增加 reject_reason
        prepared = markInitialRejections(prepared, requireText);

        Dataset<Row> initiallyRejected = prepared.filter(col("reject_reason").isNotNull());
        // 只有基础质量合格的数据才进入去重
        Dataset<Row> candidates = prepared.filter(col("reject_reason").isNull());

        Dataset<Row> urlRanked = rankBy(candidates, "url_hash");
        Dataset<Row> duplicateUrls = urlRanked
                .filter(col("_rank").gt(1))
                .drop("_rank")
                .withColumn("reject_reason", lit("duplicate_url"));
        Dataset<Row> urlUnique = urlRanked.filter(col("_rank").equalTo(1)).drop("_rank");

        Dataset<Row> bodyRanked = rankBy(urlUnique, "body_sha256");
        Dataset<Row> duplicateContent = bodyRanked
                .filter(col("_rank").gt(1))
                .drop("_rank")
                .withColumn("reject_reason", lit("duplicate_content"));
        Dataset<Row> cleanDocuments = bodyRanked
                .filter(col("_rank").equalTo(1))
                .drop("_rank");
        cleanDocuments = attachQualityFeatures(cleanDocuments);

        Dataset<Row> clean = selectColumns(cleanDocuments, CleanerColumns.CLEAN);
        Dataset<Row> rejected = selectColumns(initiallyRejected, CleanerColumns.REJECTED)
                .unionByName(selectColumns(duplicateUrls, CleanerColumns.REJECTED))
                .unionByName(selectColumns(duplicateContent, CleanerColumns.REJECTED));
        return new CleanerOutputs(clean, rejected);
    }

    public static Dataset<Row> standardizeRawEvents(Dataset<Row> raw) {
        // 创建表达式：执行时删除每行 URL 两端空白
        Column canonicalUrl = trim(col("url"));

        // 如果 Fetcher 没提供 url_hash，Cleaner 使用 URL 计算 SHA-256 兜底
        Column computedHash = when(
                canonicalUrl.isNull().or(canonicalUrl.equalTo("")),
                lit(null).cast("string")
        ).otherwise(sha2(canonicalUrl, 256));

        // withColumn 不会修改原 Dataset，而是返回一个增加或替换列的新 Dataset
        return raw
                .withColumn("url", canonicalUrl)
                .withColumn("final_url", trim(col("final_url")))
                // 优先 final_url，final_url 为空则使用 url，正则提取 host，转换成小写
                .withColumn(
                        "domain",
                        lower(regexp_extract(
                                // coalesce(a,b) 表示取第一个非 null 值
                                coalesce(col("final_url"), col("url")),
                                "^[a-zA-Z][a-zA-Z0-9+.-]*://([^/:?#]+)",
                                1
                        ))
                )
                .withColumn("url_hash", coalesce(trim(col("url_hash")), computedHash))
                .withColumn("content_type", coalesce(trim(col("content_type")), lit("")))
                .withColumn("content_type_normalized", lower(col("content_type")))
                .withColumn("body_sha256", trim(col("body_sha256")))
                .withColumn("body_bytes", coalesce(col("body_bytes"), lit(0L)))
                // 把 links=null 转成类型明确的空数组
                .withColumn(
                        "links",
                        coalesce(col("links"), expr("cast(array() as array<string>)"))
                )
                // 由时间戳派生 fetched_date，方便后面按日期分区或统计
                .withColumn("fetched_date", to_date(col("fetched_at")));
    }

    public static Dataset<Row> readBodyFiles(SparkSession spark, String inputPath) {
        return spark.read()
                // Spark 的 binaryFile 数据源会让每个文件变成一行
                .format("binaryFile")
                .option("recursiveFileLookup", "true")
                .load(inputPath)
                .select(
                        // 从文件路径提取不带扩展名的文件名
                        regexp_extract(
                                // 这是 Spark 内置函数，执行时返回当前这行来自哪个文件
                                input_file_name(),
                                "/([^/]+)\\.[^/]+$",
                                1
                        ).alias("url_hash"),
                        col("content").alias("body_content")
                );
    }

    public static Dataset<Row> attachBasicText(
            Dataset<Row> metadata,
            Dataset<Row> bodies
    ) {
        SparkSession spark = metadata.sparkSession();
        registerBasicTextUdf(spark);
        Dataset<Row> parsedBodies = bodies
                // 调用UDF函数
                .withColumn("_parsed", callUDF(BASIC_TEXT_UDF, col("body_content")))
                .select(
                        col("url_hash"),
                        col("_parsed.body_found").alias("body_found"),
                        col("_parsed.title").alias("title"),
                        col("_parsed.paragraphs").alias("paragraphs"),
                        col("_parsed.text").alias("text"),
                        col("_parsed.text_length").alias("text_length"),
                        col("_parsed.page_type").alias("page_type"),
                        col("_parsed.main_title").alias("main_title"),
                        col("_parsed.main_paragraphs").alias("main_paragraphs"),
                        col("_parsed.main_text").alias("main_text"),
                        col("_parsed.main_text_length").alias("main_text_length"),
                        col("_parsed.main_link_count").alias("main_link_count"),
                        col("_parsed.main_link_text_length").alias("main_link_text_length"),
                        col("_parsed.extractor_name").alias("extractor_name"),
                        col("_parsed.extractor_version").alias("extractor_version"),
                        col("_parsed.extraction_score").alias("extraction_score"),
                        col("_parsed.parser_name").alias("parser_name"),
                        col("_parsed.parser_version").alias("parser_version"),
                        col("_parsed.parse_error").alias("parse_error")
                );

        return metadata.join(parsedBodies, new String[]{"url_hash"}, "left")
                .withColumn("body_found", coalesce(col("body_found"), lit(false)))
                .withColumn("title", coalesce(col("title"), lit("")))
                .withColumn("paragraphs",
                        coalesce(col("paragraphs"), expr("cast(array() as array<string>)")))
                .withColumn("text", coalesce(col("text"), lit("")))
                .withColumn("text_length", coalesce(col("text_length"), lit(0L)))
                .withColumn("page_type", coalesce(col("page_type"), lit("other")))
                .withColumn("main_title", coalesce(col("main_title"), lit("")))
                .withColumn("main_paragraphs",
                        coalesce(col("main_paragraphs"), expr("cast(array() as array<string>)")))
                .withColumn("main_text", coalesce(col("main_text"), lit("")))
                .withColumn("main_text_length", coalesce(col("main_text_length"), lit(0L)))
                .withColumn("main_link_count", coalesce(col("main_link_count"), lit(0)))
                .withColumn("main_link_text_length", coalesce(col("main_link_text_length"), lit(0L)))
                .withColumn("extractor_name", coalesce(col("extractor_name"), lit("")))
                .withColumn("extractor_version", coalesce(col("extractor_version"), lit("")))
                .withColumn("extraction_score", coalesce(col("extraction_score"), lit(0.0)))
                .withColumn("parser_name", coalesce(col("parser_name"), lit("")))
                .withColumn("parser_version", coalesce(col("parser_version"), lit("")));
    }

    public static Dataset<Row> ensureTextColumns(Dataset<Row> metadata) {
        return metadata
                .withColumn("body_found", lit(false))
                .withColumn("title", lit(""))
                .withColumn("paragraphs", expr("cast(array() as array<string>)"))
                .withColumn("text", lit(""))
                .withColumn("text_length", lit(0L))
                .withColumn("page_type", lit("other"))
                .withColumn("main_title", lit(""))
                .withColumn("main_paragraphs", expr("cast(array() as array<string>)"))
                .withColumn("main_text", lit(""))
                .withColumn("main_text_length", lit(0L))
                .withColumn("main_link_count", lit(0))
                .withColumn("main_link_text_length", lit(0L))
                .withColumn("extractor_name", lit(""))
                .withColumn("extractor_version", lit(""))
                .withColumn("extraction_score", lit(0.0))
                .withColumn("parser_name", lit(""))
                .withColumn("parser_version", lit(""))
                .withColumn("parse_error", lit(null).cast("string"));
    }

    public static Dataset<Row> markInitialRejections(
            Dataset<Row> input,
            boolean requireText
    ) {
        // 拒绝规则是一条when链
        // Spark 从上到下判断，第一个命中的原因生效
        Column reason = when(
                col("url").isNull().or(col("url").equalTo("")),
                lit("missing_url")
        ).when(
                col("status_code").isNull(),
                coalesce(col("error_type"), lit("missing_status_code"))
        ).when(
                col("status_code").notEqual(200),
                coalesce(
                        col("error_type"),
                        concat(lit("http_status_"), col("status_code").cast("string"))
                )
        ).when(
                not(col("content_type_normalized").contains("text/html")),
                lit("non_html")
        ).when(
                col("body_bytes").leq(0),
                lit("empty_body")
        ).when(
                col("body_sha256").isNull().or(col("body_sha256").equalTo("")),
                lit("missing_body_hash")
        );

        if (requireText) {
            reason = reason
                    .when(
                            col("body_path").isNull().or(col("body_path").equalTo("")),
                            lit("missing_body_path")
                    )
                    .when(not(col("body_found")), lit("missing_body"))
                    .when(col("parse_error").isNotNull(), lit("parse_error"))
                    .when(col("text_length").leq(0), lit("empty_text"))
                    .when(col("text_length").lt(80), lit("too_short_text"));
        }
        return input.withColumn(
                "reject_reason",
                reason.otherwise(lit(null).cast("string"))
        );
    }

    private static Dataset<Row> rankBy(Dataset<Row> input, String partitionColumn) {
        WindowSpec window = Window.partitionBy(col(partitionColumn)).orderBy(
                col("fetched_at").asc_nulls_last(),
                col("url").asc_nulls_last()
        );
        return input.withColumn("_rank", row_number().over(window));
    }

    private static Dataset<Row> selectColumns(Dataset<Row> input, List<String> columns) {
        Column[] selected = columns.stream().map(CleaningTransforms::col).toArray(Column[]::new);
        return input.select(selected);
    }

    private static Dataset<Row> attachQualityFeatures(Dataset<Row> input) {
        SparkSession spark = input.sparkSession();
        registerQualityFeaturesUdf(spark);
        return input
                .withColumn("_quality", callUDF(
                        QUALITY_FEATURES_UDF,
                        col("main_text"),
                        col("main_paragraphs"),
                        col("main_link_count"),
                        col("main_link_text_length"),
                        col("page_type")
                ))
                .withColumn("main_text_sha256", col("_quality.main_text_sha256"))
                .withColumn("paragraph_count", col("_quality.paragraph_count"))
                .withColumn("avg_paragraph_length", col("_quality.avg_paragraph_length"))
                .withColumn("link_count", col("_quality.link_count"))
                .withColumn("link_text_ratio", col("_quality.link_text_ratio"))
                .withColumn("duplicate_line_ratio", col("_quality.duplicate_line_ratio"))
                .withColumn("control_char_ratio", col("_quality.control_char_ratio"))
                .withColumn("replacement_char_ratio", col("_quality.replacement_char_ratio"))
                .withColumn("punctuation_ratio", col("_quality.punctuation_ratio"))
                .withColumn("cjk_ratio", col("_quality.cjk_ratio"))
                .withColumn("digit_ratio", col("_quality.digit_ratio"))
                .withColumn("boilerplate_score", col("_quality.boilerplate_score"))
                .withColumn("quality_score", col("_quality.quality_score"))
                .withColumn("quality_tier", col("_quality.quality_tier"))
                .withColumn("quality_reasons", col("_quality.quality_reasons"))
                .drop("_quality");
    }

    private static Column col(String name) {
        return org.apache.spark.sql.functions.col(name);
    }

    // 注册UDF
    // UDF 对 Spark Catalyst 来说近似“黑盒函数”：Spark 能分发它，但不能深入优化 Jsoup 内部逻辑
    private static void registerBasicTextUdf(SparkSession spark) {
        // 输入一个 HTML byte[]，调用 Jsoup 解析，把 Java BasicTextDocument 转成 Spark Row
        spark.udf().register(
                BASIC_TEXT_UDF,
                (UDF1<byte[], Row>) content -> BasicTextSchema.toRow(BasicTextParser.parse(content)),
                // 明确告诉 Spark 返回 Row 的字段和类型
                BasicTextSchema.schema()
        );
    }

    private static void registerQualityFeaturesUdf(SparkSession spark) {
        spark.udf().register(
                QUALITY_FEATURES_UDF,
                (UDF5<String, Object, Integer, Long, String, Row>)
                        (mainText, mainParagraphs, mainLinkCount, mainLinkTextLength, pageType) ->
                        QualityFeaturesSchema.toRow(QualityScorer.score(
                                mainText,
                                toStringList(mainParagraphs),
                                mainLinkCount == null ? 0 : mainLinkCount,
                                mainLinkTextLength == null ? 0L : mainLinkTextLength,
                                pageType
                        )),
                QualityFeaturesSchema.schema()
        );
    }

    private static List<String> toStringList(Object value) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof Iterable<?> iterable) {
            List<String> values = new ArrayList<>();
            for (Object item : iterable) {
                if (item != null) {
                    values.add(item.toString());
                }
            }
            return values;
        }
        if (value instanceof scala.collection.Iterable<?> iterable) {
            List<String> values = new ArrayList<>();
            scala.collection.Iterator<?> iterator = iterable.iterator();
            while (iterator.hasNext()) {
                Object item = iterator.next();
                if (item != null) {
                    values.add(item.toString());
                }
            }
            return values;
        }
        return List.of(value.toString());
    }
}
