package com.example.rabbitmq.common;

import java.util.ArrayList;
import java.util.List;

/**
 * 发送结果：生成的 traceId 列表，RPC 模式额外带同步响应内容。
 */
public class SendResult {

    private List<String> traceIds = new ArrayList<>();
    private String reply;
    private String message;

    public static SendResult of(String traceId) {
        SendResult result = new SendResult();
        result.traceIds.add(traceId);
        return result;
    }

    public List<String> getTraceIds() {
        return traceIds;
    }

    public void setTraceIds(List<String> traceIds) {
        this.traceIds = traceIds;
    }

    public String getReply() {
        return reply;
    }

    public void setReply(String reply) {
        this.reply = reply;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
