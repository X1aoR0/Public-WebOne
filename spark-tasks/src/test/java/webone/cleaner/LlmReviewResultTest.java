package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class LlmReviewResultTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void parsesStructuredReviewJson() throws Exception {
        String raw = """
                {
                  "decision": "reject",
                  "total_score": 31,
                  "dimensions": {
                    "content_value": 4,
                    "coherence": 7,
                    "standalone": 4,
                    "extraction_quality": 6,
                    "originality": 3,
                    "training_value": 7
                  },
                  "confidence": 0.92,
                  "content_type": "listing_page",
                  "flags": ["list_page", "seo_content"],
                  "summary": "页面主要是房产筛选和列表信息。",
                  "reject_reason": "listing_page"
                }
                """;
        JsonNode json = MAPPER.readTree(raw);

        LlmReviewResult result = LlmReviewResult.fromJson(json, raw);

        assertEquals("reject", result.decision());
        assertEquals(31, result.totalScore());
        assertEquals(4, result.dimensions().contentValue());
        assertEquals(0.92, result.confidence());
        assertEquals("listing_page", result.contentType());
        assertEquals(List.of("list_page", "seo_content"), result.flags());
        assertEquals("listing_page", result.rejectReason());
    }
}
