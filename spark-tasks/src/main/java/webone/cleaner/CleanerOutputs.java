package webone.cleaner;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Cleaner 主转换的双输出。 */
public record CleanerOutputs(
        Dataset<Row> cleanDocuments,
        Dataset<Row> rejectedDocuments
) {
}
