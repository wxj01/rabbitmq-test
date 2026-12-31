package com.example.rabbitmq.common;

/**
 * 每种模式的发送入口统一实现该接口，MessageController 按 pattern 分发。
 */
public interface PatternSender {

    PatternType type();

    SendResult send(SendRequest request);
}
