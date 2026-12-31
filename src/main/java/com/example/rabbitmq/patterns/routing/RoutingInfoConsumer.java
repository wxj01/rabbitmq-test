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
 * Routing 消费者：只接收 routingKey=info 的消息。
 */
@Component
public class RoutingInfoConsumer {

    private static final Logger log = LoggerFactory.getLogger(RoutingInfoConsumer.class);
    private static final String CONSUMER_NAME = "info-consumer";

    private final EventBus eventBus;

    public RoutingInfoConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "ROUTING:info-consumer", queues = TopologyConfig.ROUTING_INFO_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.ROUTING.name(), envelope.getTraceId(), TopologyConfig.ROUTING_INFO_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.ROUTING)
                .queue(TopologyConfig.ROUTING_INFO_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("info 消费者收到消息"));
    }
}
