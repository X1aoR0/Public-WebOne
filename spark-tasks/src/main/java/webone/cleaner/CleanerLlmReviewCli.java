package webone.cleaner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Single-document LLM review CLI for bootstrapping Cleaner quality judging. */
public final class CleanerLlmReviewCli {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    private CleanerLlmReviewCli() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> values = parseArgs(args);
        Path input = Path.of(required(values, "input"));
        int lineNumber = Integer.parseInt(values.getOrDefault("line", "1"));
        String apiKey = resolve(values, "api-key-env", "WEBONE_LLM_API_KEY");
        String baseUrl = values.getOrDefault("base-url",
                System.getenv().getOrDefault("WEBONE_LLM_BASE_URL", DeepSeekReviewClient.DEFAULT_BASE_URL));
        String model = values.getOrDefault("model",
                System.getenv().getOrDefault("WEBONE_LLM_MODEL", DeepSeekReviewClient.DEFAULT_MODEL));

        CleanerReviewDocument document = CleanerReviewDocument.fromJson(readJsonLine(input, lineNumber));
        DeepSeekReviewClient client = new DeepSeekReviewClient(apiKey, baseUrl, model, Duration.ofSeconds(10));
        LlmReviewResult result = client.review(document);

        Map<String, Object> output = new LinkedHashMap<>();
        output.put("reviewed_at", Instant.now().toString());
        output.put("prompt_version", LlmReviewPrompt.VERSION);
        output.put("model", model);
        output.put("url", document.url());
        output.put("domain", document.domain());
        output.put("main_text_sha256", document.mainTextSha256());
        output.put("decision", result.decision());
        output.put("total_score", result.totalScore());
        output.put("dimensions", result.dimensions());
        output.put("confidence", result.confidence());
        output.put("content_type", result.contentType());
        output.put("flags", result.flags());
        output.put("summary", result.summary());
        output.put("reject_reason", result.rejectReason());
        System.out.println(MAPPER.writeValueAsString(output));
    }

    static JsonNode readJsonLine(Path input, int lineNumber) throws IOException {
        if (lineNumber <= 0) {
            throw new IllegalArgumentException("--line must be greater than zero");
        }
        try (BufferedReader reader = Files.newBufferedReader(input)) {
            String line;
            int current = 0;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                current++;
                if (current == lineNumber) {
                    return MAPPER.readTree(line);
                }
            }
        }
        throw new IllegalArgumentException("input does not contain JSON line " + lineNumber + ": " + input);
    }

    private static String resolve(Map<String, String> values, String envKeyArgument, String defaultEnvKey) {
        String envKey = values.getOrDefault(envKeyArgument, defaultEnvKey);
        String value = System.getenv(envKey);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("environment variable " + envKey + " must be set");
        }
        return value;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> values = new LinkedHashMap<>();
        for (int index = 0; index < args.length; index++) {
            String argument = args[index];
            if (!argument.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument: " + argument);
            }
            String keyValue = argument.substring(2);
            int separator = keyValue.indexOf('=');
            if (separator >= 0) {
                values.put(keyValue.substring(0, separator), keyValue.substring(separator + 1));
                continue;
            }
            if (index + 1 >= args.length || args[index + 1].startsWith("--")) {
                throw new IllegalArgumentException("missing value for argument: " + argument);
            }
            values.put(keyValue, args[++index]);
        }
        return values;
    }

    private static String required(Map<String, String> values, String key) {
        String value = values.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("--" + key + " is required");
        }
        return value;
    }
}
