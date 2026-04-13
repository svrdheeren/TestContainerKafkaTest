package com.kafkatest.producer.web;

import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.core.JsonProcessingException;

import com.kafkatest.producer.kafka.MessagePublishService;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PublishController {

    private final MessagePublishService publishService;

    public PublishController(MessagePublishService publishService) {
        this.publishService = publishService;
    }

    @GetMapping("/health")
    public String health() {
        return "ok";
    }

    @PostMapping("/publish")
    public ResponseEntity<PublishResponse> publish(@RequestBody(required = false) Map<String, Object> raw) {
        String body = null;
        String key = null;
        if (raw != null) {
            Object b = raw.get("body");
            if (b != null && !(b instanceof String)) {
                return ResponseEntity.badRequest().body(PublishResponse.failure("body must be a string"));
            }
            Object k = raw.get("key");
            if (k != null && !(k instanceof String)) {
                return ResponseEntity.badRequest().body(PublishResponse.failure("key must be a string"));
            }
            body = b != null ? (String) b : null;
            key = k != null ? (String) k : null;
        }
        try {
            var meta = publishService.publish(body, key);
            return ResponseEntity.ok(
                    PublishResponse.success(meta.id(), meta.sequence(), meta.partition(), meta.offset(), meta.topic()));
        } catch (JsonProcessingException | ExecutionException | InterruptedException | TimeoutException e) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(PublishResponse.failure(e.getMessage()));
        }
    }
}
