package webone.cleaner;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/** cleaner-service silver/llm_review JSON schema. */
public final class LlmReviewSchema {
    private LlmReviewSchema() {
    }

    public static StructType schema() {
        return new StructType()
                .add("url", DataTypes.StringType, true)
                .add("url_hash", DataTypes.StringType, true)
                .add("final_url", DataTypes.StringType, true)
                .add("domain", DataTypes.StringType, true)
                .add("title_hint", DataTypes.StringType, true)
                .add("prepared_text", DataTypes.StringType, true)
                .add("body_sha256", DataTypes.StringType, true)
                .add("body_path", DataTypes.StringType, true)
                .add("fetched_at", DataTypes.TimestampType, true)
                .add("prompt_version", DataTypes.StringType, true)
                .add("model", DataTypes.StringType, true)
                .add("decision", DataTypes.StringType, true)
                .add("page_type", DataTypes.StringType, true)
                .add("score", DataTypes.IntegerType, true)
                .add("confidence", DataTypes.DoubleType, true)
                .add("training_text", DataTypes.StringType, true)
                .add("reason", DataTypes.StringType, true)
                .add("sample_rate", DataTypes.IntegerType, true)
                .add("reviewed_at", DataTypes.TimestampType, true);
    }
}
