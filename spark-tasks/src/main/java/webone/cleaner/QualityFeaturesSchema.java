package webone.cleaner;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/** QualityScorer UDF 输出的 Spark Struct Schema。 */
public final class QualityFeaturesSchema {
    private QualityFeaturesSchema() {
    }

    public static StructType schema() {
        return new StructType()
                .add("main_text_sha256", DataTypes.StringType, false)
                .add("paragraph_count", DataTypes.IntegerType, false)
                .add("avg_paragraph_length", DataTypes.DoubleType, false)
                .add("link_count", DataTypes.IntegerType, false)
                .add("link_text_ratio", DataTypes.DoubleType, false)
                .add("duplicate_line_ratio", DataTypes.DoubleType, false)
                .add("control_char_ratio", DataTypes.DoubleType, false)
                .add("replacement_char_ratio", DataTypes.DoubleType, false)
                .add("punctuation_ratio", DataTypes.DoubleType, false)
                .add("cjk_ratio", DataTypes.DoubleType, false)
                .add("digit_ratio", DataTypes.DoubleType, false)
                .add("boilerplate_score", DataTypes.DoubleType, false)
                .add("quality_score", DataTypes.DoubleType, false)
                .add("quality_tier", DataTypes.StringType, false)
                .add("quality_reasons", DataTypes.createArrayType(DataTypes.StringType), false);
    }

    public static Row toRow(QualityFeatures features) {
        return RowFactory.create(
                features.mainTextSha256(),
                features.paragraphCount(),
                features.avgParagraphLength(),
                features.linkCount(),
                features.linkTextRatio(),
                features.duplicateLineRatio(),
                features.controlCharRatio(),
                features.replacementCharRatio(),
                features.punctuationRatio(),
                features.cjkRatio(),
                features.digitRatio(),
                features.boilerplateScore(),
                features.qualityScore(),
                features.qualityTier(),
                features.qualityReasons()
        );
    }
}
