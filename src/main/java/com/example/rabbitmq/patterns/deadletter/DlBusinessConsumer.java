package com.example.rabbitmq.patterns.deadletter;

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
 * Dead Letter 业务消费者：模拟消费失败，basicNack(requeue=false) 让消息进入死信交换机。
 */
@Component
public class DlBusinessConsumer {

    private static final Logger log = LoggerFactory.getLogger(DlBusinessConsumer.class);
    private static final String CONSUMER_NAME = "dl-business-consumer";

    private final EventBus eventBus;

    public DlBusinessConsumer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "DEAD_LETTER:dl-business-consumer", queues = TopologyConfig.DL_BUSINESS_QUEUE)
    public void onMessage(@Payload MessageEnvelope envelope, Channel channel,
                          @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        long durationMs = System.currentTimeMillis() - start;
        String traceId = envelope.getTraceId();

        String nackDetail = "消费者拒绝消息(requeue=false)，进入死信交换机";
        log.warn("[{}][trace={}] NACK queue={} consumer={} detail={}",
                PatternType.DEAD_LETTER.name(), traceId, TopologyConfig.DL_BUSINESS_QUEUE, CONSUMER_NAME, nackDetail);
        eventBus.publish(MessageEvent.of("nacked", traceId, PatternType.DEAD_LETTER)
                .queue(TopologyConfig.DL_BUSINESS_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(envelope.getPayload())
                .detail(nackDetail));

        // 消息成为死信，被路由到死信交换机绑定的死信队列
        eventBus.publish(MessageEvent.of("deadLettered", traceId, PatternType.DEAD_LETTER)
                .fromQueue(TopologyConfig.DL_BUSINESS_QUEUE)
                .dlx(TopologyConfig.DL_DLX)
                .dlq(TopologyConfig.DL_DEAD_QUEUE)
                .payload(envelope.getPayload())
                .detail("消息成为死信并路由至 " + TopologyConfig.DL_DEAD_QUEUE));

        // 拒绝且不重新入队，触发业务队列的 x-dead-letter-exchange 配置
        channel.basicNack(tag, false, false);
    }
}
