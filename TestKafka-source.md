# TestKafka

## High level app description

This repository is a **small Kafka microservices demo** with two Spring Boot modules:

| Module | Role | Main behavior |
|--------|------|----------------|
| **producer-service** | HTTP API + Kafka producer | Exposes REST endpoints (for example `POST /publish`, `GET /health`). Accepts JSON, publishes a **JSON string** as the Kafka record value to a configured topic. The HTTP response returns **acknowledgement and metadata** (ok flag, id, partition, offset, topic) — it does **not** echo the full message body the same way the Kafka value does. |
| **consumer-service** | Kafka listener + filesystem sink | A `@KafkaListener` consumes records from the topic, parses JSON, and writes **one file per message** under a configurable output directory. Each file is an **envelope** (topic, partition, offset, key, and nested `value` with the payload fields such as `body`). |

**End-to-end pattern:** API or client → **producer** writes to Kafka → **consumer** materializes messages to disk. This mirrors common production patterns (event-driven services, async pipelines), though production systems usually add schema registry, auth, DLQs, idempotency, and non-file sinks.

**Integration tests** in this project use **Testcontainers** to start a **real Confluent Kafka** image in Docker, wire **Spring Boot** to that broker via `@DynamicPropertySource`, and assert behavior at the HTTP layer, Kafka layer, or filesystem layer as appropriate.

---

## All dependencies required for tests

### Toolchain and runtime (your machine)

| Requirement | Purpose |
|-------------|---------|
| **JDK 17** | Matches `java.version` in the parent POM. |
| **Apache Maven** | Builds modules and runs `mvn test` / Surefire. |
| **Docker Engine** | Testcontainers pulls and runs `confluentinc/cp-kafka:7.6.0`. Docker must be available to the JVM (see `DockerSupport`, optional `DOCKER_HOST` / `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE` on macOS Docker Desktop). |

### Skip / gate (optional)

| Variable / property | Effect |
|---------------------|--------|
| `SKIP_DOCKER_TESTS=true` or `-DskipDockerTests=true` | Classes annotated with `@EnabledIf("dockerEnabledForTests")` are skipped when Docker tests are disabled. |

### Maven — parent (`kafka-microservices`)

| Item | Version / role |
|------|----------------|
| `spring-boot-starter-parent` | **3.4.2** — BOM for Spring Boot stack. |
| `testcontainers-bom` | **1.20.5** (import) — aligns Testcontainers artifacts. |

### Maven — producer-service (compile + test)

| Dependency | Scope | Role |
|------------|-------|------|
| `spring-boot-starter-web` | compile | REST API for `/publish`, `/health`. |
| `spring-kafka` | compile | Spring’s Kafka producer support. |
| `spring-boot-starter-test` | test | JUnit 5, AssertJ, Mockito, Spring Test, `TestRestTemplate`, etc. |
| `spring-kafka-test` | test | Spring Kafka test utilities (alongside Testcontainers in this project). |
| `testcontainers-junit-jupiter` | test | JUnit 5 integration (`@Testcontainers`, `@Container`). |
| `testcontainers-kafka` | test | `KafkaContainer`. |
| `awaitility` | test | `await()` for async Kafka delivery and polling. |

**Transitive (not declared directly but used in tests):** Apache Kafka **client** JARs (for example `KafkaConsumer`, `StringDeserializer`) come in via `spring-kafka` / `spring-kafka-test`.

### Maven — consumer-service (compile + test)

| Dependency | Scope | Role |
|------------|-------|------|
| `spring-boot-starter` | compile | Core Spring Boot (no web server in the default consumer app). |
| `spring-boot-starter-json` | compile | Jackson on the classpath for JSON. |
| `spring-kafka` | compile | `KafkaTemplate` + `@KafkaListener`. |
| `spring-boot-starter-test` | test | Same test stack as producer. |
| `spring-kafka-test` | test | Spring Kafka test support. |
| `testcontainers-junit-jupiter` | test | Testcontainers + JUnit 5. |
| `testcontainers-kafka` | test | `KafkaContainer`. |
| `awaitility` | test | Waiting for files on disk after async consumption. |

### Docker image (pulled at test run)

| Image | Used by |
|-------|---------|
| `confluentinc/cp-kafka:7.6.0` | `KafkaContainer` in both test classes. |

---

## Producer integration test — high level (`ProducerKafkaContainerTest`)

**File:** `producer-service/src/test/java/com/kafkatest/producer/ProducerKafkaContainerTest.java`

**Goal:** Prove the **producer application** works against a **real Kafka broker**: HTTP contract is correct and, where needed, the **actual record on the topic** contains the expected JSON (especially `body`).

**Mechanics (short):**

1. **Docker gate:** `@EnabledIf("dockerEnabledForTests")` — class runs only if Docker is usable and skip flags are not set (`DockerSupport`).
2. **Static initializer:** Loads `DockerSupport` **before** the `@Container` field so macOS/IDE Docker socket settings apply before Testcontainers starts Kafka.
3. **Isolated topic:** `TOPIC = "tc-producer-" + UUID` avoids collisions with other runs.
4. **Testcontainers:** `@Testcontainers` + `@Container static KafkaContainer KAFKA` starts Kafka using the Confluent image.
5. **Spring wiring:** `@DynamicPropertySource` sets `spring.kafka.bootstrap-servers` and `app.kafka.topic` from the container so the **Spring-managed producer** talks to the test broker.
6. **Black-box HTTP:** `@SpringBootTest(webEnvironment = RANDOM_PORT)` + `@LocalServerPort` + `TestRestTemplate` calls `http://localhost:{port}/publish` and `/health`.
7. **Order:** `@TestMethodOrder(OrderAnnotation.class)` and `@Order(1..3)` — the test that **reads Kafka with a raw `KafkaConsumer`** runs first so later publishes do not confuse “which record” on a shared topic.
8. **Two oracles:** (a) **HTTP** — status and response map fields; (b) **Kafka** — `awaitRecordWithBody()` uses a **standalone** `KafkaConsumer` (not Spring, not the consumer microservice) with `StringDeserializer`, subscribes to `TOPIC`, polls until a record appears, parses JSON with `ObjectMapper`.

**Why a separate `KafkaConsumer` in the test:** The HTTP response does not fully mirror the Kafka value. Verifying the topic proves serialization and producer wiring end-to-end.

---

## Producer test — full source

```java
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
```

---

## Producer test — line-by-line description

| Line(s) | Description |
|---------|-------------|
| 1 | `package` — test class lives in the same base package as the app under test (`com.kafkatest.producer`). |
| 3–7 | Imports for time (`Duration`), single-topic subscription (`Collections`), HTTP body type (`Map`), Kafka consumer config (`Properties`), and unique ids (`UUID`). |
| 9–10 | Jackson `JsonNode` and `ObjectMapper` — parse Kafka record value as JSON in the test. |
| 12 | `DockerSupport` — shared gate and optional Docker socket configuration for IDE/Maven. |
| 14–17 | Kafka consumer API: `ConsumerConfig`, `ConsumerRecords`, `KafkaConsumer`, `StringDeserializer` (bytes → `String` for key and value). |
| 18–22 | JUnit 5: method order, `@Order`, `@Test`, `@TestMethodOrder`, `@EnabledIf`. |
| 23–30 | Spring Test: `@Autowired`, `@SpringBootTest`, `TestRestTemplate`, `@LocalServerPort`, HTTP types, `DynamicPropertyRegistry` / `DynamicPropertySource`. |
| 31–34 | Testcontainers: `KafkaContainer`, `@Container`, `@Testcontainers`, `DockerImageName`. |
| 36–37 | AssertJ `assertThat` and Awaitility `await`. |
| 39–42 | Javadoc — documents that Testcontainers starts real Kafka and tests HTTP + records. |
| 43 | `@EnabledIf("dockerEnabledForTests")` — entire class skipped unless `dockerEnabledForTests()` is true. |
| 44 | `@TestMethodOrder(MethodOrderer.OrderAnnotation.class)` — honor `@Order` on methods. |
| 45 | `@SpringBootTest(...RANDOM_PORT)` — start full web context on a random port (real servlet stack). |
| 46 | `@Testcontainers` — JUnit extension manages container lifecycle. |
| 47 | Class declaration — package-private test class. |
| 49–56 | `static` block — force-load `DockerSupport` before static fields like `KAFKA` initialize; `ExceptionInInitializerError` if class missing. |
| 58–60 | `dockerEnabledForTests()` — name must match `@EnabledIf` string; delegates to `DockerSupport.dockerEnabledForTests()`. |
| 62 | `TOPIC` — unique per JVM run (`tc-producer-` + UUID). |
| 64–66 | `@Container static final KafkaContainer KAFKA` — Testcontainers starts this field’s container; image `confluentinc/cp-kafka:7.6.0`. |
| 68–72 | `@DynamicPropertySource` — before context refresh, register `spring.kafka.bootstrap-servers` from the running container and `app.kafka.topic` as `TOPIC`. |
| 74–75 | `@LocalServerPort` — inject actual HTTP port for `TestRestTemplate` URLs. |
| 77–78 | `@Autowired ObjectMapper` — same Jackson instance style as the app; used to parse consumed record JSON. |
| 80–95 | **Test 1 (`@Order(1)`):** `TestRestTemplate.postForEntity` to `/publish` with body field `testcontainers-producer-body`; assert HTTP 200, body not null, `ok` true; then `awaitRecordWithBody()` and assert JSON `body` matches (Kafka oracle). |
| 97–110 | **Test 2 (`@Order(2)`):** POST empty JSON `{}`; assert OK, `ok`, `topic` equals `TOPIC`, `id` and `offset` present — HTTP/metadata contract without reading Kafka in this method. |
| 112–119 | **Test 3 (`@Order(3)`):** GET `/health`; assert 200 and body `"ok"`. |
| 121–148 | **`awaitRecordWithBody`:** Build `Properties` with bootstrap servers from **`KAFKA`** (same broker as Spring), random **group id**, `auto.offset.reset=earliest`, string deserializers; `try-with-resources` `KafkaConsumer`; `subscribe(TOPIC)`; use **`await`** (45s max, 200ms poll interval) calling `consumer.poll(500ms)` until non-empty; parse first record’s **value** string with `objectMapper.readTree` into `holder[0]`; return `JsonNode`. On failure wrap in `AssertionError`. |

---

## Consumer integration test — high level (`ConsumerKafkaContainerTest`)

**File:** `consumer-service/src/test/java/com/kafkatest/consumer/ConsumerKafkaContainerTest.java`

**Goal:** Prove the **consumer application** (Kafka listener → JSON files) works against **real Kafka**: messages sent with **`KafkaTemplate`** from the test end up as **envelope JSON files** on disk with correct `topic` and nested `value.body`.

**Mechanics (short):**

1. **Same Docker gate** as producer: `@EnabledIf` + `DockerSupport` loaded in a `static` block before `KAFKA`.
2. **Temp output directory:** Created once in `static` (`OUTPUT_DIR`) so the listener writes under an isolated path; deleted in `@AfterAll`.
3. **Isolated topic and consumer group:** `TOPIC` and `spring.kafka.consumer.group-id` registered with random UUIDs via `@DynamicPropertySource`.
4. **No HTTP server:** `@SpringBootTest` default — only the listener and Kafka wiring start.
5. **Test as producer:** `@Autowired KafkaTemplate` and `ObjectMapper` build JSON strings and **`send(topic, key, value)`** — the **application under test** consumes asynchronously and writes files.
6. **`@BeforeEach`:** Clears `*.json` in `OUTPUT_DIR` so methods do not see stale files.
7. **Awaitility:** Waits until at least one (or two) `.json` files exist before assertions.
8. **Assertions:** Read file text, parse as JSON, check `topic` and `value.body` (and count distinct batch bodies in the second test).

**Contrast with producer test:** Producer test drives **HTTP** and may use a raw **`KafkaConsumer`** as oracle. Consumer test drives **`KafkaTemplate`** and asserts **filesystem output** from `MessageFileListener`.

---

## Consumer test — full source

```java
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
```

---

## Consumer test — line-by-line description

| Line(s) | Description |
|---------|-------------|
| 1 | `package` — `com.kafkatest.consumer` matches the consumer module. |
| 3–11 | IO (`IOException`, `Files`, `Path`), time (`Duration`, `Instant`), `Map`, `UUID`, `TimeUnit`, `Stream` for directory listing. |
| 13–14 | Jackson `JsonNode` / `ObjectMapper` for building and parsing JSON. |
| 16 | Consumer-side `DockerSupport`. |
| 18–30 | JUnit 5 lifecycle (`AfterAll`, `BeforeEach`, `Test`, `EnabledIf`), Spring (`Autowired`, `SpringBootTest`, `KafkaTemplate`, `DynamicPropertySource`), Testcontainers (`KafkaContainer`, `@Container`, `@Testcontainers`, `DockerImageName`). |
| 32–33 | AssertJ and Awaitility. |
| 35–39 | Javadoc — documents Testcontainers + `KafkaTemplate` + `MessageFileListener` file output. |
| 40 | `@EnabledIf("dockerEnabledForTests")` — skip entire class if Docker unavailable or skip env set. |
| 41 | `@SpringBootTest` — full application context without `RANDOM_PORT` (no web layer required). |
| 42 | `@Testcontainers` — manages `KAFKA` lifecycle. |
| 43 | Test class declaration. |
| 45–47 | `dockerEnabledForTests()` — bridge method for `@EnabledIf`. |
| 49–50 | Unique `TOPIC` and placeholder for `OUTPUT_DIR` (assigned in `static`). |
| 52–63 | `static` block — load `DockerSupport`; create temp directory `kafka-consumer-tc*`; wrap failures in `ExceptionInInitializerError`. |
| 65–67 | `KafkaContainer` with same Confluent image as producer tests. |
| 69–75 | `@DynamicPropertySource` — broker URL, topic, **absolute** output dir for the listener, and unique **consumer group id** per run. |
| 77–81 | Inject `KafkaTemplate<String,String>` and `ObjectMapper` for sends and JSON. |
| 83–92 | `@BeforeEach clearOutputDirectory` — delete each child under `OUTPUT_DIR` so tests start clean. |
| 94–106 | `@AfterAll removeTempOutputDirectory` — depth-first delete (sort paths descending) to remove temp tree; swallow IO errors on individual deletes. |
| 108–131 | **Test 1:** Build payload map (`id`, `sequence`, `sent_at`, `body`); serialize to JSON; `kafkaTemplate.send(TOPIC, id, json).get(30s)` blocks until send future completes; `await` until any `.json` exists; pick first `.json`; read string, parse envelope; assert `topic` and `value.body`. |
| 133–161 | **Test 2:** Loop twice — unique id and `tc-batch-{i}` body each time; send with `.get(30s)`; `await` until **at least two** `.json` files; stream files, map each to `body` via `readBodyFromEnvelope`, filter prefix `tc-batch-`, count — expect **2** distinct batch messages. |
| 163–169 | **`readBodyFromEnvelope`** — read file as string, parse JSON, navigate `value.body` as text; `RuntimeException` on IO. |
