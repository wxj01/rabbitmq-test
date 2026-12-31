package com.example.rabbitmq.patterns.topics;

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
 * Topics 消费者：order.# 队列，接收 order. 开头的路由键。
 */
@Component
public class TopicOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(TopicOrderConsumer.class);
    private static final String CONSUMER_NAME = "order-consumer";

    private final EventBus eventBus;

    public TopicOrderConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "TOPICS:order-consumer", queues = TopologyConfig.TOPIC_ORDER_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms routingKey={} payload={}",
                PatternType.TOPICS.name(), envelope.getTraceId(), TopologyConfig.TOPIC_ORDER_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getRoutingKey(), envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.TOPICS)
                .queue(TopologyConfig.TOPIC_ORDER_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("order.# 消费者收到 routingKey=" + envelope.getRoutingKey()));
    }
}
