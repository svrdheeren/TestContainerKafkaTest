package com.kafkatest.producer.web;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class PublishResponse {

    private boolean ok;
    private String id;
    private long sequence;
    private int partition;
    private long offset;
    private String topic;
    private String error;

    public static PublishResponse success(String id, long sequence, int partition, long offset, String topic) {
        PublishResponse r = new PublishResponse();
        r.ok = true;
        r.id = id;
        r.sequence = sequence;
        r.partition = partition;
        r.offset = offset;
        r.topic = topic;
        return r;
    }

    public static PublishResponse failure(String error) {
        PublishResponse r = new PublishResponse();
        r.ok = false;
        r.error = error;
        return r;
    }

    public boolean isOk() {
        return ok;
    }

    public String getId() {
        return id;
    }

    public long getSequence() {
        return sequence;
    }

    public int getPartition() {
        return partition;
    }

    public long getOffset() {
        return offset;
    }

    public String getTopic() {
        return topic;
    }

    public String getError() {
        return error;
    }
}
