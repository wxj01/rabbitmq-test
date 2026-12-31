package com.example.rabbitmq.patterns.delayed;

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
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Delayed 生产者：消息发往无消费者的延迟等待队列，设置 expiration（TTL）。
 * 到期后成为死信，经 DLX 路由到目标队列被消费（TTL + DLX 实现延迟）。
 */
@Component
public class DelayedSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(DelayedSender.class);
    private static final String DEFAULT_PAYLOAD = "delayed message";
    private static final long DEFAULT_DELAY_MS = 3000L;

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public DelayedSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.DELAYED;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        long delayMs = (request.getDelayMs() == null || request.getDelayMs() <= 0)
                ? DEFAULT_DELAY_MS : request.getDelayMs();
        String waitQueue = TopologyConfig.DELAY_WAIT_QUEUE;

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), waitQueue, payload, traceId);
            // 单条消息 TTL：到期后成为死信，由等待队列的 DLX 转发到目标队列
            MessagePostProcessor postProcessor = message -> {
                message.getMessageProperties().setExpiration(String.valueOf(delayMs));
                return message;
            };
            rabbitTemplate.convertAndSend("", waitQueue, envelope, postProcessor);

            log.info("[{}][trace={}] PRODUCE exchange=(default) routingKey={} queue={} delayMs={} payload={}",
                    type().name(), traceId, waitQueue, waitQueue, delayMs, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange("")
                    .routingKey(waitQueue)
                    .queues(List.of(waitQueue))
                    .payload(payload)
                    .detail("消息进入延迟等待队列，TTL=" + delayMs + "ms"));

            log.info("[{}][trace={}] DELAYED queue={} delayMs={}", type().name(), traceId, waitQueue, delayMs);
            eventBus.publish(MessageEvent.of("delayed", traceId, type())
                    .queue(waitQueue)
                    .delayMs(delayMs)
                    .payload(payload)
                    .detail("消息将在 " + delayMs + "ms 后转入目标队列"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
