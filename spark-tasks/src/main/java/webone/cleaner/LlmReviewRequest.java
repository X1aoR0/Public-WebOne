package webone.cleaner;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;

/** Chat-completion payload for a single Cleaner document review. */
public record LlmReviewRequest(
        String model,
        double temperature,
        List<Message> messages,
        @JsonProperty("response_format")
        ResponseFormat responseFormat
) {
    public record Message(String role, String content) {
    }

    public record ResponseFormat(String type) {
    }

    public static LlmReviewRequest jsonObject(
            String model,
            String systemPrompt,
            Map<String, Object> userPayload
    ) {
        String payloadJson = LlmReviewPrompt.toJson(userPayload);
        return new LlmReviewRequest(
                model,
                0.0,
                List.of(
                        new Message("system", systemPrompt),
                        new Message("user", payloadJson)
                ),
                new ResponseFormat("json_object")
        );
    }
}
