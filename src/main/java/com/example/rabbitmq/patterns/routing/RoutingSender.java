package com.example.rabbitmq.patterns.routing;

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
import java.util.Set;

/**
 * Routing 生产者：按 routingKey 精确匹配队列。
 * info -> info + all；error -> error + all；warning -> all。
 */
@Component
public class RoutingSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(RoutingSender.class);
    private static final String DEFAULT_PAYLOAD = "routing message";
    private static final String DEFAULT_ROUTING_KEY = "info";
    private static final Set<String> VALID_ROUTING_KEYS = Set.of("info", "error", "warning");

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public RoutingSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.ROUTING;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String routingKey = request.getRoutingKey();
        if (routingKey == null || !VALID_ROUTING_KEYS.contains(routingKey.trim())) {
            routingKey = DEFAULT_ROUTING_KEY;
        } else {
            routingKey = routingKey.trim();
        }
        String exchange = TopologyConfig.ROUTING_EXCHANGE;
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
                    .detail("routingKey=" + routingKey + " 路由到 " + queues.size() + " 个队列"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }

    /** 根据 direct 交换机绑定关系推导命中的队列 */
    private List<String> resolveQueues(String routingKey) {
        List<String> queues = new ArrayList<>();
        if ("info".equals(routingKey)) {
            queues.add(TopologyConfig.ROUTING_INFO_QUEUE);
        } else if ("error".equals(routingKey)) {
            queues.add(TopologyConfig.ROUTING_ERROR_QUEUE);
        }
        // all 队列绑定了 info / error / warning，三种路由键都会命中
        queues.add(TopologyConfig.ROUTING_ALL_QUEUE);
        return queues;
    }
}
