package com.example.rabbitmq.common;

import java.util.UUID;

/**
 * 生成短 traceId，贯穿 生产者 -> MQ -> 消费者 -> 看板事件。
 */
public final class TraceContext {

    private TraceContext() {
    }

    public static String newTraceId() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
