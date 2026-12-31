package com.example.rabbitmq.common;

/**
 * 看板 / REST API 发消息的统一请求体。
 */
public class SendRequest {

    private PatternType pattern;
    private String routingKey;
    private String payload;
    private Integer count = 1;
    private Integer priority = 0;
    private Long delayMs = 3000L;
    /** 死信触发方式：NACK（默认） */
    private String trigger = "NACK";
    /** Confirms 场景：NORMAL（正常路由）/ NO_ROUTE（不存在路由键） */
    private String scenario = "NORMAL";

    public PatternType getPattern() {
        return pattern;
    }

    public void setPattern(PatternType pattern) {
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

    public Integer getCount() {
        return count;
    }

    public void setCount(Integer count) {
        this.count = count;
    }

    public Integer getPriority() {
        return priority;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public Long getDelayMs() {
        return delayMs;
    }

    public void setDelayMs(Long delayMs) {
        this.delayMs = delayMs;
    }

    public String getTrigger() {
        return trigger;
    }

    public void setTrigger(String trigger) {
        this.trigger = trigger;
    }

    public String getScenario() {
        return scenario;
    }

    public void setScenario(String scenario) {
        this.scenario = scenario;
    }
}
