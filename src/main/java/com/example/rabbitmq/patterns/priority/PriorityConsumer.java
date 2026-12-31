package com.example.rabbitmq.patterns.priority;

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

/**
 * Priority 消费者：每条消息处理 800ms，便于观察队列积压时高优先级消息先被消费。
 */
@Component
public class PriorityConsumer {

    private static final Logger log = LoggerFactory.getLogger(PriorityConsumer.class);
    private static final String CONSUMER_NAME = "priority-consumer";
    /** 模拟每条消息的处理耗时（毫秒） */
    private static final long WORK_TIME_MS = 800L;

    private final EventBus eventBus;

    public PriorityConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "PRIORITY:priority-consumer", queues = TopologyConfig.PRIORITY_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Message amqpMessage, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        Integer priority = amqpMessage.getMessageProperties().getPriority();
        if (priority == null) {
            priority = 0;
        }
        sleep(WORK_TIME_MS);
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} priority={} duration={}ms payload={}",
                PatternType.PRIORITY.name(), envelope.getTraceId(), TopologyConfig.PRIORITY_QUEUE,
                CONSUMER_NAME, priority, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.PRIORITY)
                .queue(TopologyConfig.PRIORITY_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail("优先级=" + priority));
    }

    private void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
