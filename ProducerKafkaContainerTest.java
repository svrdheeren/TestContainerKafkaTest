package com.kafkatest.producer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.kafkatest.producer.support.DockerSupport;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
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
 * starts a real Kafka broker in Docker, boots the producer app, calls HTTP endpoints, and verifies records.
 */
@EnabledIf("dockerEnabledForTests")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class ProducerKafkaContainerTest {

    static {
        // Must run before {@link #KAFKA}: configures docker.host for IDE + Docker Desktop before Testcontainers runs.
        try {
            Class.forName(DockerSupport.class.getName());
        } catch (ClassNotFoundException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static boolean dockerEnabledForTests() {
        return DockerSupport.dockerEnabledForTests();
    }

    private static final String TOPIC = "tc-producer-" + UUID.randomUUID();

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @DynamicPropertySource
    static void registerKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("app.kafka.topic", () -> TOPIC);
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper objectMapper;

    @Test
    @Order(1)
    void publishPost_placesJsonOnKafkaTopic() {
        var rest = new TestRestTemplate();
        ResponseEntity<Map> response = rest.postForEntity(
                "http://localhost:" + port + "/publish",
                Map.of("body", "testcontainers-producer-body"),
                Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().get("ok")).isEqualTo(Boolean.TRUE);

        JsonNode recordValue = awaitRecordWithBody();
        assertThat(recordValue.get("body").asText()).isEqualTo("testcontainers-producer-body");
    }

    @Test
    @Order(2)
    void publishPost_withEmptyJson_returnsOkAndTopicMetadata() {
        var rest = new TestRestTemplate();
        ResponseEntity<Map> response =
                rest.postForEntity("http://localhost:" + port + "/publish", Map.of(), Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().get("ok")).isEqualTo(Boolean.TRUE);
        assertThat(response.getBody().get("topic")).isEqualTo(TOPIC);
        assertThat(response.getBody().get("id")).isNotNull();
        assertThat(response.getBody().get("offset")).isNotNull();
    }

    @Test
    @Order(3)
    void healthGet_returnsOk() {
        var rest = new TestRestTemplate();
        ResponseEntity<String> response = rest.getForEntity("http://localhost:" + port + "/health", String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isEqualTo("ok");
    }

    private JsonNode awaitRecordWithBody() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "tc-read-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));
            JsonNode[] holder = new JsonNode[1];
            await().atMost(Duration.ofSeconds(45)).pollInterval(Duration.ofMillis(200)).until(() -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    return false;
                }
                try {
                    holder[0] = objectMapper.readTree(records.iterator().next().value());
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                return true;
            });
            return holder[0];
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
