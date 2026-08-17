package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** Minimal DeepSeek chat-completions client for one Cleaner LLM review. */
public final class DeepSeekReviewClient {
    public static final String DEFAULT_BASE_URL = "https://api.deepseek.com";
    public static final String DEFAULT_MODEL = "deepseek-chat";

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    private final HttpClient http;
    private final String apiKey;
    private final String baseUrl;
    private final String model;

    public DeepSeekReviewClient(String apiKey, String baseUrl, String model, Duration timeout) {
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalArgumentException("DeepSeek api key must be non-empty");
        }
        this.apiKey = apiKey;
        this.baseUrl = trimTrailingSlash(baseUrl == null || baseUrl.isBlank() ? DEFAULT_BASE_URL : baseUrl);
        this.model = model == null || model.isBlank() ? DEFAULT_MODEL : model;
        this.http = HttpClient.newBuilder()
                .connectTimeout(timeout == null ? Duration.ofSeconds(10) : timeout)
                .build();
    }

    public LlmReviewResult review(CleanerReviewDocument document) throws IOException, InterruptedException {
        Map<String, Object> payload = LlmReviewPrompt.userPayload(document);
        LlmReviewRequest request = LlmReviewRequest.jsonObject(
                model,
                LlmReviewPrompt.systemPrompt(),
                payload
        );
        String requestJson = MAPPER.writeValueAsString(request);
        HttpRequest httpRequest = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/chat/completions"))
                .timeout(Duration.ofSeconds(90))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + apiKey)
                .POST(HttpRequest.BodyPublishers.ofString(requestJson))
                .build();

        HttpResponse<String> response = http.send(httpRequest, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("deepseek status " + response.statusCode() + ": " + response.body());
        }
        JsonNode root = MAPPER.readTree(response.body());
        String content = root.path("choices").path(0).path("message").path("content").asText("");
        if (content.isBlank()) {
            throw new IOException("deepseek response did not include choices[0].message.content");
        }
        JsonNode reviewJson = MAPPER.readTree(content);
        return LlmReviewResult.fromJson(reviewJson, content);
    }

    private static String trimTrailingSlash(String value) {
        String trimmed = value.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
