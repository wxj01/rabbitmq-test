package com.example.rabbitmq.patterns.rpc;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEnvelope;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternSender;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.common.SendRequest;
import com.example.rabbitmq.common.SendResult;
import com.example.rabbitmq.common.TraceContext;
import com.example.rabbitmq.config.TopologyConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * RPC 客户端：使用 convertSendAndReceive 同步等待服务端响应（Direct Reply-to）。
 */
@Component
public class RpcSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(RpcSender.class);
    private static final String DEFAULT_PAYLOAD = "hello rpc";
    private static final String TIMEOUT_REPLY = "(超时无响应)";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public RpcSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.RPC;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String queue = TopologyConfig.RPC_REQUEST_QUEUE;

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        String lastReply = null;
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), queue, payload, traceId);

            // 先推送 produced，看板可先展示请求进入队列
            log.info("[{}][trace={}] PRODUCE exchange=(default) routingKey={} queue={} payload={}",
                    type().name(), traceId, queue, queue, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange("")
                    .routingKey(queue)
                    .queues(List.of(queue))
                    .payload(payload)
                    .detail("同步等待 rpc-server 响应"));

            // 同步调用，超时（reply-timeout=5000ms）或异常时返回 null
            Object rawReply = null;
            try {
                rawReply = rabbitTemplate.convertSendAndReceive(queue, envelope);
            } catch (Exception e) {
                log.warn("[{}][trace={}] RPC 调用异常: {}", type().name(), traceId, e.getMessage());
            }
            String reply = rawReply == null ? TIMEOUT_REPLY : String.valueOf(rawReply);
            lastReply = reply;

            log.info("[{}][trace={}] REPLY correlationId={} reply={}", type().name(), traceId, traceId, reply);
            eventBus.publish(MessageEvent.of("rpcReply", traceId, type())
                    .payload(payload)
                    .detail(reply));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        result.setReply(lastReply);
        return result;
    }
}
