package com.kafkatest.consumer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.kafkatest.consumer.support.DockerSupport;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration tests using <a href="https://java.testcontainers.org/modules/kafka/">Testcontainers Kafka</a>:
 * starts a real Kafka broker in Docker, boots the consumer app, publishes JSON via {@link KafkaTemplate},
 * and asserts envelope files written by {@link com.kafkatest.consumer.kafka.MessageFileListener}.
 */
@EnabledIf("dockerEnabledForTests")
@SpringBootTest
@Testcontainers
class ConsumerKafkaContainerTest {

    static boolean dockerEnabledForTests() {
        return DockerSupport.dockerEnabledForTests();
    }

    private static final String TOPIC = "tc-consumer-" + UUID.randomUUID();
    private static final Path OUTPUT_DIR;

    static {
        try {
            Class.forName(DockerSupport.class.getName());
        } catch (ClassNotFoundException e) {
            throw new ExceptionInInitializerError(e);
        }
        try {
            OUTPUT_DIR = Files.createTempDirectory("kafka-consumer-tc");
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @DynamicPropertySource
    static void registerKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("app.kafka.topic", () -> TOPIC);
        registry.add("app.output-dir", () -> OUTPUT_DIR.toAbsolutePath().toString());
        registry.add("spring.kafka.consumer.group-id", () -> "tc-group-" + UUID.randomUUID());
    }

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    ObjectMapper objectMapper;

    @BeforeEach
    void clearOutputDirectory() throws IOException {
        if (Files.isDirectory(OUTPUT_DIR)) {
            try (Stream<Path> stream = Files.list(OUTPUT_DIR)) {
                for (Path p : stream.toList()) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }

    @AfterAll
    static void removeTempOutputDirectory() throws IOException {
        if (Files.isDirectory(OUTPUT_DIR)) {
            try (Stream<Path> walk = Files.walk(OUTPUT_DIR)) {
                walk.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                    }
                });
            }
        }
    }

    @Test
    void listener_persistsOneEnvelopeJsonFile() throws Exception {
        String id = UUID.randomUUID().toString();
        String json = objectMapper.writeValueAsString(
                Map.of("id", id, "sequence", 1L, "sent_at", Instant.now().toString(), "body", "tc-single-message"));
        kafkaTemplate.send(TOPIC, id, json).get(30, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(200)).until(() -> {
            try (Stream<Path> s = Files.list(OUTPUT_DIR)) {
                return s.anyMatch(p -> p.toString().endsWith(".json"));
            } catch (IOException e) {
                return false;
            }
        });

        Path file;
        try (Stream<Path> s = Files.list(OUTPUT_DIR)) {
            file = s.filter(p -> p.toString().endsWith(".json")).findFirst().orElseThrow();
        }

        JsonNode envelope = objectMapper.readTree(Files.readString(file));
        assertThat(envelope.get("topic").asText()).isEqualTo(TOPIC);
        assertThat(envelope.get("value").get("body").asText()).isEqualTo("tc-single-message");
    }

    @Test
    void listener_persistsSeparateFileForEachMessage() throws Exception {
        for (int i = 0; i < 2; i++) {
            String id = UUID.randomUUID().toString();
            String json = objectMapper.writeValueAsString(
                    Map.of(
                            "id", id,
                            "sequence", (long) (i + 1),
                            "sent_at", Instant.now().toString(),
                            "body", "tc-batch-" + i));
            kafkaTemplate.send(TOPIC, id, json).get(30, TimeUnit.SECONDS);
        }

        await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(200)).until(() -> {
            try (Stream<Path> s = Files.list(OUTPUT_DIR)) {
                return s.filter(p -> p.toString().endsWith(".json")).count() >= 2;
            } catch (IOException e) {
                return false;
            }
        });

        try (Stream<Path> s = Files.list(OUTPUT_DIR)) {
            long count = s.filter(p -> p.toString().endsWith(".json"))
                    .map(this::readBodyFromEnvelope)
                    .filter(b -> b.startsWith("tc-batch-"))
                    .count();
            assertThat(count).isEqualTo(2);
        }
    }

    private String readBodyFromEnvelope(Path path) {
        try {
            return objectMapper.readTree(Files.readString(path)).get("value").get("body").asText();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
