package com.example.rabbitmq.patterns.helloworld;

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

import java.util.List;

/**
 * Hello World 生产者：直接发往默认交换机，按队列名路由。
 */
@Component
public class HelloWorldSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(HelloWorldSender.class);
    private static final String DEFAULT_PAYLOAD = "hello rabbitmq";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public HelloWorldSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.HELLO_WORLD;
    }

    @Override
    public SendResult send(SendRequest request) {
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String traceId = TraceContext.newTraceId();
        String queue = TopologyConfig.HELLO_QUEUE;

        MessageEnvelope envelope = MessageEnvelope.create(type(), queue, payload, traceId);
        // 默认交换机 ""：routingKey 等于队列名
        rabbitTemplate.convertAndSend("", queue, envelope);

        log.info("[{}][trace={}] PRODUCE exchange=(default) routingKey={} queue={} payload={}",
                type().name(), traceId, queue, queue, payload);
        eventBus.publish(MessageEvent.of("produced", traceId, type())
                .exchange("")
                .routingKey(queue)
                .queues(List.of(queue))
                .payload(payload)
                .detail("发送到队列 " + queue));
        return SendResult.of(traceId);
    }
}
