package com.example.rabbitmq.patterns.confirms;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEnvelope;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternSender;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.common.SendRequest;
import com.example.rabbitmq.common.SendResult;
import com.example.rabbitmq.common.TraceContext;
import com.example.rabbitmq.config.TopologyConfig;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Publisher Confirms / Returns 生产者：
 * - NORMAL 场景：使用正常 routingKey，broker 返回 confirm ack；
 * - NO_ROUTE 场景：使用不存在的 routingKey，mandatory=true 触发 Returns 退回，同时仍收到 confirm ack。
 * <p>
 * 回调注册在单例 RabbitTemplate 上，通过 correlationData id 前缀 "CONFIRMS:" 与消息头
 * x-pattern=CONFIRMS 区分，仅处理本模式的消息。
 */
@Component
public class ConfirmsSender implements PatternSender {

    private static final Logger log = LoggerFactory.getLogger(ConfirmsSender.class);
    private static final String DEFAULT_PAYLOAD = "confirm message";
    private static final String CORRELATION_PREFIX = "CONFIRMS:";
    private static final String NO_ROUTE_KEY = "confirm.missing";

    private final RabbitTemplate rabbitTemplate;
    private final EventBus eventBus;

    public ConfirmsSender(RabbitTemplate rabbitTemplate, EventBus eventBus) {
        this.rabbitTemplate = rabbitTemplate;
        this.eventBus = eventBus;
    }

    @PostConstruct
    public void initCallbacks() {
        // broker 确认回调：ack=true 表示已确认收到，false 表示被拒绝
        rabbitTemplate.setConfirmCallback((correlationData, ack, cause) -> {
            String id = correlationData == null ? null : correlationData.getId();
            if (id == null || !id.startsWith(CORRELATION_PREFIX)) {
                return;
            }
            String traceId = id.substring(CORRELATION_PREFIX.length());
            String detail = Boolean.TRUE.equals(ack)
                    ? "broker 确认收到"
                    : "broker 拒绝" + (cause == null || cause.isBlank() ? "" : ": " + cause);
            log.info("[{}][trace={}] CONFIRM ack={} detail={}", PatternType.CONFIRMS.name(), traceId, ack, detail);
            eventBus.publish(MessageEvent.of("confirmed", traceId, PatternType.CONFIRMS)
                    .ack(ack)
                    .detail(detail));
        });

        // mandatory 消息无法路由时被退回
        rabbitTemplate.setReturnsCallback(returned -> {
            Message message = returned.getMessage();
            Object patternHeader = message.getMessageProperties().getHeader("x-pattern");
            if (!PatternType.CONFIRMS.name().equals(patternHeader)) {
                // 非本模式消息，忽略
                return;
            }
            Object traceHeader = message.getMessageProperties().getHeader("x-trace-id");
            String traceId = traceHeader == null ? null : traceHeader.toString();
            if (traceId == null) {
                traceId = message.getMessageProperties().getMessageId();
            }
            if (traceId == null) {
                traceId = message.getMessageProperties().getCorrelationId();
            }
            if (traceId == null) {
                traceId = "unknown";
            }
            String detail = returned.getReplyCode() + " " + returned.getReplyText();
            log.info("[{}][trace={}] RETURN exchange={} routingKey={} detail={}",
                    PatternType.CONFIRMS.name(), traceId, returned.getExchange(), returned.getRoutingKey(), detail);
            eventBus.publish(MessageEvent.of("returned", traceId, PatternType.CONFIRMS)
                    .exchange(returned.getExchange())
                    .routingKey(returned.getRoutingKey())
                    .detail(detail));
        });
    }

    @Override
    public PatternType type() {
        return PatternType.CONFIRMS;
    }

    @Override
    public SendResult send(SendRequest request) {
        int count = (request.getCount() == null || request.getCount() <= 0) ? 1 : request.getCount();
        String payload = (request.getPayload() == null || request.getPayload().isBlank())
                ? DEFAULT_PAYLOAD : request.getPayload();
        boolean noRoute = "NO_ROUTE".equalsIgnoreCase(request.getScenario() == null ? "" : request.getScenario().trim());
        String routingKey = noRoute ? NO_ROUTE_KEY : TopologyConfig.CONFIRMS_ROUTING_KEY;
        List<String> queues = noRoute ? List.of() : List.of(TopologyConfig.CONFIRMS_QUEUE);
        String exchange = TopologyConfig.CONFIRMS_EXCHANGE;

        SendResult result = new SendResult();
        List<String> traceIds = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            String traceId = TraceContext.newTraceId();
            MessageEnvelope envelope = MessageEnvelope.create(type(), routingKey, payload, traceId);

            // correlationData id 带前缀，供 ConfirmCallback 识别本模式
            CorrelationData correlationData = new CorrelationData(CORRELATION_PREFIX + traceId);
            // 设置 messageId / 自定义头，供 ReturnsCallback 反查 traceId 与模式
            MessagePostProcessor postProcessor = message -> {
                message.getMessageProperties().setMessageId(traceId);
                message.getMessageProperties().setCorrelationId(traceId);
                message.getMessageProperties().setHeader("x-pattern", PatternType.CONFIRMS.name());
                message.getMessageProperties().setHeader("x-trace-id", traceId);
                return message;
            };
            rabbitTemplate.convertAndSend(exchange, routingKey, envelope, postProcessor, correlationData);

            log.info("[{}][trace={}] PRODUCE exchange={} routingKey={} queues={} payload={} scenario={}",
                    type().name(), traceId, exchange, routingKey, queues, payload, noRoute ? "NO_ROUTE" : "NORMAL");
            eventBus.publish(MessageEvent.of("produced", traceId, type())
                    .exchange(exchange)
                    .routingKey(routingKey)
                    .queues(queues)
                    .payload(payload)
                    .detail(noRoute ? "使用不存在的路由键，等待 returned + confirm" : "正常路由，等待 broker confirm"));
            traceIds.add(traceId);
        }
        result.setTraceIds(traceIds);
        return result;
    }
}
