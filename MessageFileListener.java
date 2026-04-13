package com.kafkatest.consumer.kafka;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.PostConstruct;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageFileListener {

    private static final Logger log = LoggerFactory.getLogger(MessageFileListener.class);

    private final ObjectMapper objectMapper;
    private final Path outputDir;

    public MessageFileListener(ObjectMapper objectMapper, @Value("${app.output-dir}") String outputDir) {
        this.objectMapper = objectMapper;
        this.outputDir = Path.of(outputDir).toAbsolutePath().normalize();
    }

    @PostConstruct
    void logOutputDir() {
        log.info("Consumer writing message files to: {}", outputDir);
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(ConsumerRecord<String, String> record) throws IOException {
        Files.createDirectories(outputDir);
        JsonNode value = objectMapper.readTree(record.value());
        String msgId = value.hasNonNull("id") ? value.get("id").asText() : "no-id";
        String fname = sanitizeFileName(record.offset() + "_" + msgId + ".json");
        Path path = outputDir.resolve(fname);

        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("topic", record.topic());
        envelope.put("partition", record.partition());
        envelope.put("offset", record.offset());
        envelope.put("key", record.key());
        envelope.put("value", objectMapper.readValue(record.value(), Object.class));

        Files.writeString(path, objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(envelope), StandardCharsets.UTF_8);
        log.info("Saved {} (offset={})", path.getFileName(), record.offset());
    }

    private static String sanitizeFileName(String name) {
        StringBuilder sb = new StringBuilder(name.length());
        for (char c : name.toCharArray()) {
            if (Character.isLetterOrDigit(c) || c == '-' || c == '_' || c == '.') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.toString();
    }
}
