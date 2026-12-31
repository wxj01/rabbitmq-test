package com.example.rabbitmq.common;

import java.util.List;

/**
 * 推送至看板的事件模型（JSON 经 SSE 发送）。
 * 字段多为可选，按事件类型填充对应字段。
 */
public class MessageEvent {

    /** produced | consumed | nacked | deadLettered | delayed | confirmed | returned | rpcReply | consumerState */
    public String type;
    public String traceId;
    public String pattern;
    public String exchange;
    public String routingKey;
    public List<String> queues;
    public String queue;
    public String consumerName;
    public Long durationMs;
    public String payload;
    /** 人类可读摘要 / 响应内容 / 原因 */
    public String detail;
    public Boolean ack;
    public Long delayMs;
    public String fromQueue;
    public String dlx;
    public String dlq;
    public Long timestamp;
    public Boolean running;

    public static MessageEvent of(String type, String traceId, PatternType pattern) {
        MessageEvent event = new MessageEvent();
        event.type = type;
        event.traceId = traceId;
        event.pattern = pattern == null ? null : pattern.name();
        event.timestamp = System.currentTimeMillis();
        return event;
    }

    public MessageEvent exchange(String exchange) {
        this.exchange = exchange;
        return this;
    }

    public MessageEvent routingKey(String routingKey) {
        this.routingKey = routingKey;
        return this;
    }

    public MessageEvent queues(List<String> queues) {
        this.queues = queues;
        return this;
    }

    public MessageEvent queue(String queue) {
        this.queue = queue;
        return this;
    }

    public MessageEvent consumerName(String consumerName) {
        this.consumerName = consumerName;
        return this;
    }

    public MessageEvent durationMs(Long durationMs) {
        this.durationMs = durationMs;
        return this;
    }

    public MessageEvent payload(String payload) {
        this.payload = payload;
        return this;
    }

    public MessageEvent detail(String detail) {
        this.detail = detail;
        return this;
    }

    public MessageEvent ack(Boolean ack) {
        this.ack = ack;
        return this;
    }

    public MessageEvent delayMs(Long delayMs) {
        this.delayMs = delayMs;
        return this;
    }

    public MessageEvent fromQueue(String fromQueue) {
        this.fromQueue = fromQueue;
        return this;
    }

    public MessageEvent dlx(String dlx) {
        this.dlx = dlx;
        return this;
    }

    public MessageEvent dlq(String dlq) {
        this.dlq = dlq;
        return this;
    }

    public MessageEvent running(Boolean running) {
        this.running = running;
        return this;
    }
}
