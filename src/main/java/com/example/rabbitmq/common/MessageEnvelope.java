package com.example.rabbitmq.common;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.UUID;

/**
 * 所有模式统一的消息信封，作为 JSON 在 MQ 中传输。
 */
public class MessageEnvelope {

    private String messageId;
    private String traceId;
    private String pattern;
    private String routingKey;
    private String payload;
    private String producer;
    private String createdAt;

    public MessageEnvelope() {
    }

    public static MessageEnvelope create(PatternType pattern, String routingKey, String payload, String traceId) {
        MessageEnvelope envelope = new MessageEnvelope();
        envelope.messageId = UUID.randomUUID().toString();
        envelope.traceId = traceId;
        envelope.pattern = pattern.name();
        envelope.routingKey = routingKey;
        envelope.payload = payload;
        envelope.producer = "dashboard";
        envelope.createdAt = OffsetDateTime.now().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        return envelope;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getTraceId() {
        return traceId;
    }

    public void setTraceId(String traceId) {
        this.traceId = traceId;
    }

    public String getPattern() {
        return pattern;
    }

    public void setPattern(String pattern) {
        this.pattern = pattern;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public void setRoutingKey(String routingKey) {
        this.routingKey = routingKey;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public String getProducer() {
        return producer;
    }

    public void setProducer(String producer) {
        this.producer = producer;
    }

    public String getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(String createdAt) {
        this.createdAt = createdAt;
    }
}
