package com.example.rabbitmq.patterns.pubsub;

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
 * Publish/Subscribe 邮件服务消费者：监听 fanout 交换机绑定的 email 队列。
 */
@Component
public class PubSubEmailConsumer {

    private static final Logger log = LoggerFactory.getLogger(PubSubEmailConsumer.class);
    private static final String CONSUMER_NAME = "email-consumer";

    private final EventBus eventBus;

    public PubSubEmailConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "PUB_SUB:email-consumer", queues = TopologyConfig.PUBSUB_EMAIL_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.PUB_SUB.name(), envelope.getTraceId(), TopologyConfig.PUBSUB_EMAIL_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.PUB_SUB)
                .queue(TopologyConfig.PUBSUB_EMAIL_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("邮件服务收到广播消息"));
    }
}
