package com.kafkatest.producer.kafka;

import com.fasterxml.jackson.annotation.JsonProperty;

public record MessagePayload(
        String id,
        long sequence,
        @JsonProperty("sent_at") String sentAt,
        String body
) {
}
