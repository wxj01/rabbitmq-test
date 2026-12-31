package com.example.rabbitmq.common;

/**
 * 全部通信模式枚举。name() 作为事件与 API 中的模式标识。
 */
public enum PatternType {
    HELLO_WORLD("Hello World 简单队列"),
    WORK_QUEUE("Work Queue 工作队列"),
    PUB_SUB("Publish/Subscribe 发布订阅"),
    ROUTING("Routing 路由"),
    TOPICS("Topics 主题"),
    RPC("RPC 请求响应"),
    CONFIRMS("Publisher Confirms 可靠投递"),
    DELAYED("Delayed 延迟消息"),
    DEAD_LETTER("Dead Letter 死信队列"),
    PRIORITY("Priority 优先级队列");

    private final String title;

    PatternType(String title) {
        this.title = title;
    }

    public String getTitle() {
        return title;
    }
}
