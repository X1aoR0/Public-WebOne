package webone.cleaner;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import scala.collection.JavaConverters;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

final class CleanerExportTest {
    @Test
    void convertsSparkRowsScalaCollectionsAndTimesToJsonValues() {
        StructType nestedSchema = new StructType(new StructField[]{
                new StructField("label", DataTypes.StringType, false, Metadata.empty())
        });
        Row nested = new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(
                new Object[]{"child"},
                nestedSchema
        );
        StructType schema = new StructType(new StructField[]{
                new StructField(
                        "paragraphs",
                        DataTypes.createArrayType(DataTypes.StringType),
                        false,
                        Metadata.empty()
                ),
                new StructField("nested", nestedSchema, false, Metadata.empty()),
                new StructField("fetched_at", DataTypes.TimestampType, false, Metadata.empty()),
                new StructField("crawl_date", DataTypes.DateType, false, Metadata.empty())
        });
        Row row = new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(
                new Object[]{
                        JavaConverters.asScalaBufferConverter(List.of("first", "second")).asScala().toSeq(),
                        nested,
                        Timestamp.from(Instant.parse("2026-08-09T03:00:00Z")),
                        Date.valueOf(LocalDate.of(2026, 8, 9))
                },
                schema
        );

        Map<String, Object> converted = CleanerExport.rowToMap(row);

        assertInstanceOf(List.class, converted.get("paragraphs"));
        assertEquals(List.of("first", "second"), converted.get("paragraphs"));
        assertEquals(Map.of("label", "child"), converted.get("nested"));
        assertEquals("2026-08-09T03:00:00Z", converted.get("fetched_at"));
        assertEquals("2026-08-09", converted.get("crawl_date"));
    }
}
