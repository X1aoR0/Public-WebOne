package webone.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;

import java.nio.charset.StandardCharsets;

/**
 * 从 domain_feedback JSON 中取出 domain 作为 Kafka message key。
 *
 * <p>用 domain 做 key，保证同一 domain 的反馈落在同一分区、被 Frontier 顺序消费。
 * 解析失败时返回 null key，Kafka 会退化为轮询分区，不影响 Frontier 幂等。</p>
 */
final class DomainKeySerializationSchema implements SerializationSchema<String> {
    private static final long serialVersionUID = 1L;

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        objectMapper = new ObjectMapper();
    }

    @Override
    public byte[] serialize(String feedbackJson) {
        if (feedbackJson == null || feedbackJson.isBlank()) {
            return null;
        }
        try {
            if (objectMapper == null) {
                objectMapper = new ObjectMapper();
            }
            JsonNode node = objectMapper.readTree(feedbackJson);
            JsonNode domain = node.get("domain");
            if (domain == null || domain.isNull()) {
                return null;
            }
            String value = domain.asText("");
            return value.isEmpty() ? null : value.getBytes(StandardCharsets.UTF_8);
        } catch (Exception exc) {
            return null;
        }
    }
}
