package com.example.rabbitmq.patterns.confirms;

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
 * Confirms 消费者：消费正常路由到 confirms 队列的消息。
 */
@Component
public class ConfirmsConsumer {

    private static final Logger log = LoggerFactory.getLogger(ConfirmsConsumer.class);
    private static final String CONSUMER_NAME = "confirms-consumer";

    private final EventBus eventBus;

    public ConfirmsConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "CONFIRMS:confirms-consumer", queues = TopologyConfig.CONFIRMS_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.CONFIRMS.name(), envelope.getTraceId(), TopologyConfig.CONFIRMS_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.CONFIRMS)
                .queue(TopologyConfig.CONFIRMS_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("confirms 消费者收到消息"));
    }
}
