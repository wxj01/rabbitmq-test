package com.example.rabbitmq.patterns.pubsub;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEnvelope;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternSender;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.common.SendRequest;
import com.example.rabbitmq.common.SendResult;
import com.example.rabbitmq.common.TraceContext;
import com.example.rabbitmq.config.TopologyConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Publish/Subscribe 生产者：消息发往 fanout 交换机，路由键被忽略，
 * 每条消息复制到 email、sms 两个队列。
 */
@Component
public class PubSubSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(PubSubSender.class);
    private static final String DEFAULT_PAYLOAD = "hello pubsub";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public PubSubSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.PUB_SUB;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String exchange = TopologyConfig.PUBSUB_EXCHANGE;
        List<String> queues = List.of(TopologyConfig.PUBSUB_EMAIL_QUEUE, TopologyConfig.PUBSUB_SMS_QUEUE);

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            // fanout 交换机忽略路由键，统一用 ""
            MessageEnvelope envelope = MessageEnvelope.create(type(), "", payload, traceId);
            rabbitTemplate.convertAndSend(exchange, "", envelope);

            log.info("[{}][trace={}] PRODUCE exchange={} routingKey=(fanout忽略) queues={} payload={}",
                    type().name(), traceId, exchange, queues, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange(exchange)
                    .routingKey("")
                    .queues(queues)
                    .payload(payload)
                    .detail("fanout 广播到 " + queues.size() + " 个队列"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
