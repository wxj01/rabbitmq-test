package com.example.rabbitmq.patterns.deadletter;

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
 * Dead Letter 生产者：消息发往业务交换机，由业务消费者 nack(requeue=false) 触发死信路由。
 */
@Component
public class DeadLetterSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterSender.class);
    private static final String DEFAULT_PAYLOAD = "dead letter message";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public DeadLetterSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.DEAD_LETTER;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String exchange = TopologyConfig.DL_BUSINESS_EXCHANGE;
        String routingKey = TopologyConfig.DL_BUSINESS_ROUTING_KEY;
        List<String> queues = List.of(TopologyConfig.DL_BUSINESS_QUEUE);

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), routingKey, payload, traceId);
            rabbitTemplate.convertAndSend(exchange, routingKey, envelope);

            log.info("[{}][trace={}] PRODUCE exchange={} routingKey={} queues={} payload={} trigger={}",
                    type().name(), traceId, exchange, routingKey, queues, payload,
                    request.getTrigger() == null ? "NACK" : request.getTrigger());
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange(exchange)
                    .routingKey(routingKey)
                    .queues(queues)
                    .payload(payload)
                    .detail("发送到业务队列 " + TopologyConfig.DL_BUSINESS_QUEUE + "，等待消费者拒绝"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
