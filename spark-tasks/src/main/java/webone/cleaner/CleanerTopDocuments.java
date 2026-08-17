package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.apache.spark.sql.functions.col;

/** 为每个 Cleaner 小时作业输出轻量、可直接展示的高质量文本 Top 10。 */
public final class CleanerTopDocuments {
    public static final int LIMIT = 10;

    private CleanerTopDocuments() {
    }

    public static void main(String[] args) {
        Map<String, String> values = parseArgs(args);
        String input = required(values, "input");
        String output = required(values, "output");
        SparkSession spark = SparkSession.builder()
                .appName("webone-cleaner-top-documents")
                .master(values.getOrDefault("master", "local[*]"))
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        try {
            write(spark.read().parquet(input), output);
        } finally {
            spark.stop();
        }
    }

    public static Dataset<Row> select(Dataset<Row> cleanDocuments) {
        return cleanDocuments
                .orderBy(
                        col("quality_score").desc(),
                        col("main_text_length").desc(),
                        col("text_length").desc(),
                        col("url").asc()
                )
                .limit(LIMIT)
                .select(
                        "url",
                        "domain",
                        "title",
                        "main_title",
                        "fetched_at",
                        "quality_score",
                        "quality_tier",
                        "quality_reasons",
                        "page_type",
                        "main_text_length",
                        "text_length",
                        "main_text"
                );
    }

    public static void write(Dataset<Row> cleanDocuments, String outputPath) {
        select(cleanDocuments)
                .coalesce(1)
                .write()
                .mode(SaveMode.Overwrite)
                .option("compression", "none")
                .json(outputPath);
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < args.length; index++) {
            String argument = args[index];
            if (!argument.startsWith("--") || index + 1 >= args.length) {
                throw new IllegalArgumentException("arguments must use --key value: " + argument);
            }
            values.put(argument.substring(2), args[++index]);
        }
        return values;
    }

    private static String required(Map<String, String> values, String key) {
        String value = values.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("--" + key + " is required");
        }
        return value;
    }
}
