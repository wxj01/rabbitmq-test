package com.example.rabbitmq.patterns.helloworld;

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
 * Hello World 消费者：单消费者，收到即手动 ACK。
 */
@Component
public class HelloWorldConsumer {

    private static final Logger log = LoggerFactory.getLogger(HelloWorldConsumer.class);
    private static final String CONSUMER_NAME = "hello-consumer";

    private final EventBus eventBus;

    public HelloWorldConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "HELLO_WORLD:hello-consumer", queues = TopologyConfig.HELLO_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.HELLO_WORLD.name(), envelope.getTraceId(), TopologyConfig.HELLO_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.HELLO_WORLD)
                .queue(TopologyConfig.HELLO_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("消费成功"));
    }
}
