package webone.cleaner;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

/** Parsed JSON object returned by the LLM judge. */
public record LlmReviewResult(
        String decision,
        @JsonProperty("total_score")
        int totalScore,
        Dimensions dimensions,
        double confidence,
        @JsonProperty("content_type")
        String contentType,
        List<String> flags,
        String summary,
        @JsonProperty("reject_reason")
        String rejectReason,
        @JsonProperty("raw_json")
        String rawJson
) {
    public record Dimensions(
            @JsonProperty("content_value")
            int contentValue,
            int coherence,
            int standalone,
            @JsonProperty("extraction_quality")
            int extractionQuality,
            int originality,
            @JsonProperty("training_value")
            int trainingValue
    ) {
    }

    public static LlmReviewResult fromJson(JsonNode root, String rawJson) {
        JsonNode dimensions = root.path("dimensions");
        return new LlmReviewResult(
                root.path("decision").asText("review"),
                root.path("total_score").asInt(0),
                new Dimensions(
                        dimensions.path("content_value").asInt(0),
                        dimensions.path("coherence").asInt(0),
                        dimensions.path("standalone").asInt(0),
                        dimensions.path("extraction_quality").asInt(0),
                        dimensions.path("originality").asInt(0),
                        dimensions.path("training_value").asInt(0)
                ),
                root.path("confidence").asDouble(0.0),
                root.path("content_type").asText("other"),
                strings(root.path("flags")),
                root.path("summary").asText(""),
                root.path("reject_reason").isNull() ? null : root.path("reject_reason").asText(null),
                rawJson
        );
    }

    private static List<String> strings(JsonNode node) {
        if (!node.isArray()) {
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
}
