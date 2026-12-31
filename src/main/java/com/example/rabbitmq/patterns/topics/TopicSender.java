package com.example.rabbitmq.patterns.topics;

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
 * Topics 生产者：按通配符绑定规则路由。
 * order.# 匹配 order. 开头；*.pay 匹配恰好两段且第二段为 pay；# 匹配全部。
 */
@Component
public class TopicSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(TopicSender.class);
    private static final String DEFAULT_PAYLOAD = "topic message";
    private static final String DEFAULT_ROUTING_KEY = "order.pay.success";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public TopicSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.TOPICS;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String routingKey = (request.getRoutingKey() == null || request.getRoutingKey().isBlank())
                ? DEFAULT_ROUTING_KEY : request.getRoutingKey().trim();
        String exchange = TopologyConfig.TOPIC_EXCHANGE;
        List<String> queues = resolveQueues(routingKey);

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), routingKey, payload, traceId);
            rabbitTemplate.convertAndSend(exchange, routingKey, envelope);

            log.info("[{}][trace={}] PRODUCE exchange={} routingKey={} queues={} payload={}",
                    type().name(), traceId, exchange, routingKey, queues, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange(exchange)
                    .routingKey(routingKey)
                    .queues(queues)
                    .payload(payload)
                    .detail("routingKey=" + routingKey + " 匹配 " + queues.size() + " 个队列"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }

    /** 按 topic 绑定规则推导命中的队列 */
    private List<String> resolveQueues(String routingKey) {
        List<String> queues = new ArrayList<>();
        // order.#
        if (routingKey.startsWith("order.")) {
            queues.add(TopologyConfig.TOPIC_ORDER_QUEUE);
        }
        // *.pay：恰好两段，第二段为 pay
        String[] parts = routingKey.split("\\.");
        if (parts.length == 2 && "pay".equals(parts[1])) {
            queues.add(TopologyConfig.TOPIC_PAY_QUEUE);
        }
        // # 始终匹配
        queues.add(TopologyConfig.TOPIC_ALL_QUEUE);
        return queues;
    }
}
