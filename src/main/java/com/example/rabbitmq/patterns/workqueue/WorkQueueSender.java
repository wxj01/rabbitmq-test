package com.example.rabbitmq.patterns.workqueue;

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
 * Work Queue 生产者：按 count 批量发送任务，由 3 个 worker 竞争消费。
 */
@Component
public class WorkQueueSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(WorkQueueSender.class);
    private static final String DEFAULT_PAYLOAD = "task";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public WorkQueueSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @Override
    public PatternType type() {
        return PatternType.WORK_QUEUE;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String basePayload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        String queue = TopologyConfig.WORK_QUEUE;

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String payload = count > 1 ? basePayload + "-" + i : basePayload;
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), queue, payload, traceId);
            rabbitTemplate.convertAndSend("", queue, envelope);

            log.info("[{}][trace={}] PRODUCE exchange=(default) routingKey={} queue={} payload={}",
                    type().name(), traceId, queue, queue, payload);
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange("")
                    .routingKey(queue)
                    .queues(List.of(queue))
                    .payload(payload)
                    .detail("第 " + i + "/" + count + " 条任务"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
