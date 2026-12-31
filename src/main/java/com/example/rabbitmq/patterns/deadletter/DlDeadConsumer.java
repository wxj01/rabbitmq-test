package com.example.rabbitmq.patterns.deadletter;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEnvelope;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.config.TopologyConfig;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Dead Letter 死信消费者：消费死信队列，从 x-death 头读取死信原因。
 */
@Component
public class DlDeadConsumer {

    private static final Logger log = LoggerFactory.getLogger(DlDeadConsumer.class);
    private static final String CONSUMER_NAME = "dl-dead-consumer";

    private final EventBus eventBus;

    public DlDeadConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "DEAD_LETTER:dl-dead-consumer", queues = TopologyConfig.DL_DEAD_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Message amqpMessage, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        String deathReason = extractDeathReason(amqpMessage);
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms deathReason={} payload={}",
                PatternType.DEAD_LETTER.name(), envelope.getTraceId(), TopologyConfig.DL_DEAD_QUEUE,
                CONSUMER_NAME, durationMs, deathReason, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.DEAD_LETTER)
                .queue(TopologyConfig.DL_DEAD_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("死信消费者收到消息（" + deathReason + "）"));
    }

    /** 从消息属性的 x-death 头提取死信原因，取不到时返回"未知原因" */
    private String extractDeathReason(Message amqpMessage) {
        List<Map<String, ?>> xDeath = amqpMessage.getMessageProperties().getXDeathHeader();
        if (xDeath == null || xDeath.isEmpty()) {
            return "未知原因";
        }
        Map<String, ?> first = xDeath.get(0);
        return "reason=" + first.get("reason") + ", from=" + first.get("queue");
    }
}
