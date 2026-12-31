package com.example.rabbitmq.patterns.workqueue;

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
 * Work Queue 消费者：3 个 worker（prefetch=1、手动 ACK），每个任务模拟 1200ms 耗时，
 * 消息在 3 个 worker 间轮询分发。
 */
@Component
public class WorkQueueConsumer {

    private static final Logger log = LoggerFactory.getLogger(WorkQueueConsumer.class);
    /** 模拟每个任务的处理耗时（毫秒） */
    private static final long WORK_TIME_MS = 1200L;

    private final EventBus eventBus;

    public WorkQueueConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "WORK_QUEUE:worker-1", queues = TopologyConfig.WORK_QUEUE)
    public void onMessageWorker1(@Payload MessageEnvelope envelope, Channel channel,
                                 @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        handle("worker-1", envelope, channel, tag);
    }

    @RabbitListener(id = "WORK_QUEUE:worker-2", queues = TopologyConfig.WORK_QUEUE)
    public void onMessageWorker2(@Payload MessageEnvelope envelope, Channel channel,
                                 @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        handle("worker-2", envelope, channel, tag);
    }

    @RabbitListener(id = "WORK_QUEUE:worker-3", queues = TopologyConfig.WORK_QUEUE)
    public void onMessageWorker3(@Payload MessageEnvelope envelope, Channel channel,
                                 @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        handle("worker-3", envelope, channel, tag);
    }

    private void handle(String consumerName, MessageEnvelope envelope, Channel channel, long tag) throws IOException {
        long start = System.currentTimeMillis();
        sleep(WORK_TIME_MS);
        channel.basicAck(tag, false);
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={}",
                PatternType.WORK_QUEUE.name(), envelope.getTraceId(), TopologyConfig.WORK_QUEUE,
                consumerName, durationMs, envelope.getPayload());
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.WORK_QUEUE)
                .queue(TopologyConfig.WORK_QUEUE)
                .consumerName(consumerName)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail(consumerName + " 处理完成"));
    }

    private void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
