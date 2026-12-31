package com.example.rabbitmq.patterns.delayed;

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
 * Delayed 消费者：监听延迟目标队列，消息在等待队列 TTL 到期后才转到这里。
 */
@Component
public class DelayedConsumer {

    private static final Logger log = LoggerFactory.getLogger(DelayedConsumer.class);
    private static final String CONSUMER_NAME = "delay-consumer";

    private final EventBus eventBus;

    public DelayedConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "DELAYED:delay-consumer", queues = TopologyConfig.DELAY_TARGET_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.DELAYED.name(), envelope.getTraceId(), TopologyConfig.DELAY_TARGET_QUEUE,
                CONSUMER_NAME, durationMs, envelope.getPayload());
        // TTL 到期后消息作为死信经 DLX 转入目标队列，这里补充死信转发事件以完整呈现流转链路
        eventBus.publish(MessageEvent.of("deadLettered", envelope.getTraceId(), PatternType.DELAYED)
                .fromQueue(TopologyConfig.DELAY_WAIT_QUEUE)
                .dlx(TopologyConfig.DELAY_DLX)
                .dlq(TopologyConfig.DELAY_TARGET_QUEUE)
                .payload(envelope.getPayload())
                .detail("TTL 到期，消息经死信交换机 " + TopologyConfig.DELAY_DLX + " 转入目标队列"));
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.DELAYED)
                .queue(TopologyConfig.DELAY_TARGET_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("延迟到期，消息转入目标队列并被消费"));
    }
}
