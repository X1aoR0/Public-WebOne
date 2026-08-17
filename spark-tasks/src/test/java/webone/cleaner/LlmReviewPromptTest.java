package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LlmReviewPromptTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void buildsPayloadWithStableVersionAndTextSamples() {
        String text = "A".repeat(2_100) + "M".repeat(2_100) + "Z".repeat(2_100);
        CleanerReviewDocument document = new CleanerReviewDocument(
                "https://example.com/a",
                "example.com",
                "Title",
                "Main",
                "article",
                text.length(),
                text.length(),
                3,
                0.8,
                "high",
                List.of("ok"),
                "hash",
                text
        );

        Map<String, Object> payload = LlmReviewPrompt.userPayload(document);
        @SuppressWarnings("unchecked")
        Map<String, Object> doc = (Map<String, Object>) payload.get("document");
        @SuppressWarnings("unchecked")
        Map<String, String> samples = (Map<String, String>) doc.get("text_samples");

        assertEquals(LlmReviewPrompt.VERSION, payload.get("task_version"));
        assertEquals(2_000, samples.get("beginning").length());
        assertEquals(2_000, samples.get("middle").length());
        assertEquals(2_000, samples.get("ending").length());
        assertTrue(samples.get("beginning").startsWith("A"));
        assertTrue(samples.get("middle").contains("M"));
        assertTrue(samples.get("ending").startsWith("Z"));
    }

    @Test
    void serializesChatRequestWithDeepSeekJsonObjectResponseFormat() throws Exception {
        LlmReviewRequest request = LlmReviewRequest.jsonObject(
                "deepseek-chat",
                "system",
                Map.of("document", Map.of("url", "https://example.com"))
        );

        JsonNode json = MAPPER.readTree(LlmReviewPrompt.toJson(request));

        assertEquals("deepseek-chat", json.path("model").asText());
        assertEquals("json_object", json.path("response_format").path("type").asText());
        assertFalse(json.has("responseFormat"));
        assertEquals("system", json.path("messages").path(0).path("role").asText());
        assertEquals("user", json.path("messages").path(1).path("role").asText());
    }
}
