package webone.cleaner;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/** Fetcher Raw Storage metadata 的稳定 Spark Schema。 */
public final class RawMetadataSchema {
    private RawMetadataSchema() {
    }

    public static StructType schema() {
        return new StructType()
                .add("url", DataTypes.StringType, true)
                .add("final_url", DataTypes.StringType, true)
                .add("url_hash", DataTypes.StringType, true)
                .add("fetch_mode", DataTypes.StringType, true)
                // 最后一个 true 表示 nullable，允许抓取超时时没有状态码
                .add("status_code", DataTypes.IntegerType, true)
                .add("content_type", DataTypes.StringType, true)
                .add("elapsed_ms", DataTypes.LongType, true)
                .add("body_path", DataTypes.StringType, true)
                .add("body_sha256", DataTypes.StringType, true)
                .add("body_bytes", DataTypes.LongType, true)
                // 表示 links 不是 JSON 字符串，而是字符串数组。
                .add("links", DataTypes.createArrayType(DataTypes.StringType), true)
                .add("error_type", DataTypes.StringType, true)
                // Spark 读取时直接解析为时间戳，后面可以排序和派生日期
                .add("fetched_at", DataTypes.TimestampType, true);
    }
}
