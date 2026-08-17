package webone.cleaner;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/** Jsoup UDF 输出的 Spark Struct Schema。 */
public final class BasicTextSchema {
    private BasicTextSchema() {
    }

    public static StructType schema() {
        return new StructType()
                .add("body_found", DataTypes.BooleanType, false)
                .add("title", DataTypes.StringType, false)
                .add("paragraphs", DataTypes.createArrayType(DataTypes.StringType), false)
                .add("text", DataTypes.StringType, false)
                .add("text_length", DataTypes.LongType, false)
                .add("page_type", DataTypes.StringType, false)
                .add("main_title", DataTypes.StringType, false)
                .add("main_paragraphs", DataTypes.createArrayType(DataTypes.StringType), false)
                .add("main_text", DataTypes.StringType, false)
                .add("main_text_length", DataTypes.LongType, false)
                .add("main_link_count", DataTypes.IntegerType, false)
                .add("main_link_text_length", DataTypes.LongType, false)
                .add("extractor_name", DataTypes.StringType, false)
                .add("extractor_version", DataTypes.StringType, false)
                .add("extraction_score", DataTypes.DoubleType, false)
                .add("parser_name", DataTypes.StringType, false)
                .add("parser_version", DataTypes.StringType, false)
                .add("parse_error", DataTypes.StringType, true);
    }

    public static Row toRow(BasicTextDocument document) {
        return RowFactory.create(
                document.bodyFound(),
                document.title(),
                document.paragraphs(),
                document.text(),
                document.textLength(),
                document.pageType(),
                document.mainTitle(),
                document.mainParagraphs(),
                document.mainText(),
                document.mainTextLength(),
                document.mainLinkCount(),
                document.mainLinkTextLength(),
                document.extractorName(),
                document.extractorVersion(),
                document.extractionScore(),
                document.parserName(),
                document.parserVersion(),
                document.parseError()
        );
    }
}
