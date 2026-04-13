package com.kafkatest.producer.kafka;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class MessagePublishService {

    public record PublishedMessageMeta(String id, long sequence, int partition, long offset, String topic) {
    }

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final AtomicLong sequence = new AtomicLong(0);

    @Value("${app.kafka.topic}")
    private String topic;

    public MessagePublishService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public PublishedMessageMeta publish(String body, String messageKey)
            throws JsonProcessingException, ExecutionException, InterruptedException, TimeoutException {
        long seq = sequence.incrementAndGet();
        String id = (messageKey != null && !messageKey.isBlank()) ? messageKey : UUID.randomUUID().toString();
        String text = body != null ? body : "Hello from producer (message #" + seq + ")";
        MessagePayload payload = new MessagePayload(id, seq, Instant.now().toString(), text);
        String json = objectMapper.writeValueAsString(payload);
        var result = kafkaTemplate.send(topic, id, json).get(10, TimeUnit.SECONDS);
        var meta = result.getRecordMetadata();
        return new PublishedMessageMeta(id, seq, meta.partition(), meta.offset(), meta.topic());
    }
}
