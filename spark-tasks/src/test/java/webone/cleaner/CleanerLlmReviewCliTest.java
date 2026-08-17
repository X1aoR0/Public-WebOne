package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class CleanerLlmReviewCliTest {
    @TempDir
    Path temp;

    @Test
    void readsRequestedJsonLineAndMapsCleanerDocument() throws Exception {
        Path input = temp.resolve("clean.jsonl");
        Files.write(input, List.of(
                "{\"url\":\"https://first.example\",\"main_text\":\"first\"}",
                "{\"url\":\"https://second.example\",\"domain\":\"example.com\",\"title\":\"Second\","
                        + "\"main_title\":\"Second Main\",\"page_type\":\"article\",\"text_length\":120,"
                        + "\"main_text_length\":100,\"paragraph_count\":3,\"quality_score\":0.8,"
                        + "\"quality_tier\":\"high\",\"quality_reasons\":[\"ok\"],"
                        + "\"main_text_sha256\":\"hash\",\"main_text\":\"second body\"}"
        ));

        JsonNode line = CleanerLlmReviewCli.readJsonLine(input, 2);
        CleanerReviewDocument document = CleanerReviewDocument.fromJson(line);

        assertEquals("https://second.example", document.url());
        assertEquals("example.com", document.domain());
        assertEquals("Second Main", document.mainTitle());
        assertEquals(100L, document.mainTextLength());
        assertEquals(List.of("ok"), document.qualityReasons());
    }

    @Test
    void rejectsInvalidLineNumber() {
        assertThrows(IllegalArgumentException.class, () -> CleanerLlmReviewCli.readJsonLine(temp.resolve("missing"), 0));
    }
}
