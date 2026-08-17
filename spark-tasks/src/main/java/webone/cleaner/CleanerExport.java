package webone.cleaner;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.Tuple2;

import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/** 将 Cleaner Parquet 导出为不压缩、可直接查看的 JSONL 和格式化预览。 */
public final class CleanerExport {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    private CleanerExport() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> values = parseArgs(args);
        String input = required(values, "input");
        Path output = Path.of(required(values, "output"));
        int previewCount = Integer.parseInt(values.getOrDefault("preview-count", "100"));

        SparkSession spark = SparkSession.builder()
                .appName("webone-cleaner-export")
                .master(values.getOrDefault("master", "local[4]"))
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            Files.createDirectories(output);
            exportDataset(spark, input + "/clean_documents", output, "clean_documents", previewCount);
            exportDataset(spark, input + "/rejected_documents", output, "rejected_documents", previewCount);
            copyMetrics(input, output);
        } finally {
            spark.stop();
        }
    }

    private static void exportDataset(
            SparkSession spark,
            String input,
            Path output,
            String name,
            int previewCount
    ) throws IOException {
        Dataset<Row> rows = spark.read().parquet(input).cache();
        Path temp = output.resolve("." + name + "-json");
        deleteRecursively(temp);
        rows.coalesce(1)
                .write()
                .mode("overwrite")
                .option("compression", "none")
                .json(temp.toString());
        Path part;
        try (Stream<Path> files = Files.list(temp)) {
            part = files.filter(path -> path.getFileName().toString().startsWith("part-"))
                    .findFirst()
                    .orElseThrow();
        }
        Files.move(part, output.resolve(name + ".jsonl"), StandardCopyOption.REPLACE_EXISTING);
        deleteRecursively(temp);

        List<Map<String, Object>> preview = new ArrayList<>();
        for (Row row : rows.limit(previewCount).collectAsList()) {
            preview.add(rowToMap(row));
        }
        MAPPER.writeValue(output.resolve(name + ".preview.json").toFile(), preview);
        System.out.printf("%s=%d%n", name, rows.count());
    }

    static Map<String, Object> rowToMap(Row row) {
        Map<String, Object> value = new LinkedHashMap<>();
        String[] names = row.schema().fieldNames();
        for (int index = 0; index < names.length; index++) {
            value.put(names[index], toJsonValue(row.get(index)));
        }
        return value;
    }

    /**
     * Spark Row 的数组和 Map 在运行时通常是 Scala 集合。导出前统一转换成
     * Jackson 能稳定识别的 JSON 原生结构，避免预览文件暴露 Scala 对象内部属性。
     */
    static Object toJsonValue(Object value) {
        if (value == null
                || value instanceof String
                || value instanceof Number
                || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Row nestedRow) {
            return rowToMap(nestedRow);
        }
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant().toString();
        }
        if (value instanceof Date date) {
            return date.toLocalDate().toString();
        }
        if (value instanceof TemporalAccessor temporal) {
            return temporal.toString();
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> converted = new LinkedHashMap<>();
            map.forEach((key, item) -> converted.put(String.valueOf(key), toJsonValue(item)));
            return converted;
        }
        if (value instanceof Collection<?> collection) {
            List<Object> converted = new ArrayList<>(collection.size());
            collection.forEach(item -> converted.add(toJsonValue(item)));
            return converted;
        }
        if (value instanceof scala.collection.Map<?, ?> map) {
            Map<String, Object> converted = new LinkedHashMap<>();
            scala.collection.Iterator<?> iterator = map.iterator();
            while (iterator.hasNext()) {
                Tuple2<?, ?> entry = (Tuple2<?, ?>) iterator.next();
                converted.put(String.valueOf(entry._1()), toJsonValue(entry._2()));
            }
            return converted;
        }
        if (value instanceof scala.collection.Iterable<?> iterable) {
            List<Object> converted = new ArrayList<>();
            scala.collection.Iterator<?> iterator = iterable.iterator();
            while (iterator.hasNext()) {
                converted.add(toJsonValue(iterator.next()));
            }
            return converted;
        }
        if (value.getClass().isArray()) {
            int length = Array.getLength(value);
            List<Object> converted = new ArrayList<>(length);
            for (int index = 0; index < length; index++) {
                converted.add(toJsonValue(Array.get(value, index)));
            }
            return converted;
        }
        return String.valueOf(value);
    }

    private static void copyMetrics(String input, Path output) throws IOException {
        Path metricsDirectory = Path.of(input, "metrics");
        try (Stream<Path> files = Files.list(metricsDirectory)) {
            Path part = files.filter(path -> path.getFileName().toString().startsWith("part-"))
                    .findFirst()
                    .orElseThrow();
            Files.copy(part, output.resolve("summary.json"), StandardCopyOption.REPLACE_EXISTING);
        }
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

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (Stream<Path> files = Files.walk(path)) {
            for (Path child : files.sorted((left, right) -> right.compareTo(left)).toList()) {
                Files.deleteIfExists(child);
            }
        }
    }
}
