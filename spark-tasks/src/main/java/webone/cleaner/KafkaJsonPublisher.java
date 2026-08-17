package webone.cleaner;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

/** Small synchronous Kafka JSON publisher for Cleaner feedback events. */
public final class KafkaJsonPublisher<T> implements FeedbackPublisher<T> {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    private final Producer<String, String> producer;
    private final String topic;

    public KafkaJsonPublisher(String bootstrapServers, String topic, String clientId) {
        this(createProducer(bootstrapServers, clientId), topic);
    }

    KafkaJsonPublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void publish(String key, T feedback)
            throws JsonProcessingException, ExecutionException, InterruptedException {
        String payload = OBJECT_MAPPER.writeValueAsString(feedback);
        producer.send(new ProducerRecord<>(topic, key, payload)).get();
    }

    @Override
    public void close() {
        producer.flush();
        producer.close();
    }

    private static Producer<String, String> createProducer(String bootstrapServers, String clientId) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrapServers);
        properties.put("client.id", clientId);
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        properties.put("acks", "all");
        return new KafkaProducer<>(properties);
    }
}
