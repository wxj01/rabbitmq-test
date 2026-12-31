package com.example.rabbitmq.patterns.routing;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEnvelope;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.config.TopologyConfig;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Routing 消费者：all 队列绑定了 info/error/warning，三种路由键的消息都会收到。
 */
@Component
public class RoutingAllConsumer {

    private static final Logger log = LoggerFactory.getLogger(RoutingAllConsumer.class);
    private static final String CONSUMER_NAME = "all-consumer";

    private final EventBus eventBus;

    public RoutingAllConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "ROUTING:all-consumer", queues = TopologyConfig.ROUTING_ALL_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms routingKey={} payload={}",
                PatternType.ROUTING.name(), envelope.getTraceId(), TopologyConfig.ROUTING_ALL_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getRoutingKey(), envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.ROUTING)
                .queue(TopologyConfig.ROUTING_ALL_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("all 消费者收到 routingKey=" + envelope.getRoutingKey() + " 的消息"));
    }
}
