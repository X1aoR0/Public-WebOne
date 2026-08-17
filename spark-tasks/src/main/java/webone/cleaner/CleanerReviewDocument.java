package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

/** Minimal Cleaner row projection used by the LLM review prompt. */
public record CleanerReviewDocument(
        String url,
        String domain,
        String title,
        String mainTitle,
        String pageType,
        long textLength,
        long mainTextLength,
        int paragraphCount,
        double qualityScore,
        String qualityTier,
        List<String> qualityReasons,
        String mainTextSha256,
        String mainText
) {
    public CleanerReviewDocument {
        url = nullToEmpty(url);
        domain = nullToEmpty(domain);
        title = nullToEmpty(title);
        mainTitle = nullToEmpty(mainTitle);
        pageType = nullToEmpty(pageType);
        qualityTier = nullToEmpty(qualityTier);
        mainTextSha256 = nullToEmpty(mainTextSha256);
        mainText = nullToEmpty(mainText);
        qualityReasons = qualityReasons == null ? List.of() : List.copyOf(qualityReasons);
    }

    public static CleanerReviewDocument fromJson(JsonNode node) {
        return new CleanerReviewDocument(
                text(node, "url"),
                text(node, "domain"),
                text(node, "title"),
                text(node, "main_title"),
                text(node, "page_type"),
                longValue(node, "text_length"),
                longValue(node, "main_text_length"),
                intValue(node, "paragraph_count"),
                doubleValue(node, "quality_score"),
                text(node, "quality_tier"),
                stringList(node.get("quality_reasons")),
                text(node, "main_text_sha256"),
                text(node, "main_text")
        );
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? "" : value.asText("");
    }

    private static long longValue(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? 0L : value.asLong(0L);
    }

    private static int intValue(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? 0 : value.asInt(0);
    }

    private static double doubleValue(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? 0.0 : value.asDouble(0.0);
    }

    private static List<String> stringList(JsonNode node) {
        if (node == null || !node.isArray()) {
            return List.of();
        }
        List<String> values = new ArrayList<>();
        for (JsonNode item : node) {
            if (!item.isNull()) {
                values.add(item.asText(""));
            }
        }
        return values;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
