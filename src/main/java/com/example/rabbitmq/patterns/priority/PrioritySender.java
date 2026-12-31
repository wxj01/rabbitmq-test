package com.example.rabbitmq.patterns.priority;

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
 * Priority 生产者：为每条消息设置 priority（0~10，越界截断），
 * 队列中积压多条消息时优先级高的先被消费。
 */
@Component
public class PrioritySender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(PrioritySender.class);
    private static final String DEFAULT_PAYLOAD = "priority message";
    private static final int MIN_PRIORITY = 0;
    private static final int MAX_PRIORITY = 10;

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public PrioritySender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.PRIORITY;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        int rawPriority = request.getPriority() == null ? 0 : request.getPriority();
        int priority = Math.max(MIN_PRIORITY, Math.min(MAX_PRIORITY, rawPriority));
        String queue = TopologyConfig.PRIORITY_QUEUE;

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), queue, payload, traceId);
            MessagePostProcessor postProcessor = message -> {
                message.getMessageProperties().setPriority(priority);
                return message;
            };
            rabbitTemplate.convertAndSend("", queue, envelope, postProcessor);

            log.info("[{}][trace={}] PRODUCE exchange=(default) routingKey={} queue={} priority={} payload={}",
                    type().name(), traceId, queue, queue, priority, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange("")
                    .routingKey(queue)
                    .queues(List.of(queue))
                    .payload(payload)
                    .detail("priority=" + priority + "，第 " + i + "/" + count + " 条"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
