package com.example.rabbitmq.patterns.rpc;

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
 * RPC 服务端：监听请求队列，处理后将返回值作为响应发回 replyTo（Direct Reply-to）。
 * 手动 ACK 模式下需先 ack 再返回结果。
 */
@Component
public class RpcServer {

    private static final Logger log = LoggerFactory.getLogger(RpcServer.class);
    private static final String CONSUMER_NAME = "rpc-server";

    private final EventBus eventBus;

    public RpcServer(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @RabbitListener(id = "RPC:rpc-server", queues = TopologyConfig.RPC_REQUEST_QUEUE)
    public String onRequest(@Payload MessageEnvelope envelope, Channel channel,
                            @Header(AmqpHeaders.DELIVERY_TAG) long tag) throws IOException {
        long start = System.currentTimeMillis();
        // 手动 ACK：先确认消息，再返回响应
        channel.basicAck(tag, false);

        String payload = envelope.getPayload() == null ? "" : envelope.getPayload();
        String reply = payload.toUpperCase() + " -> handled by rpc-server";
        long durationMs = System.currentTimeMillis() - start;

        log.info("[{}][trace={}] CONSUME queue={} consumer={} duration={}ms payload={} reply={}",
                PatternType.RPC.name(), envelope.getTraceId(), TopologyConfig.RPC_REQUEST_QUEUE,
                CONSUMER_NAME, durationMs, payload, reply);
        eventBus.publish(MessageEvent.of("consumed", envelope.getTraceId(), PatternType.RPC)
                .queue(TopologyConfig.RPC_REQUEST_QUEUE)
                .consumerName(CONSUMER_NAME)
                .durationMs(durationMs)
                .payload(payload)
                .detail(reply));
        // 返回值经 replyTo + correlationId 回传给客户端
        return reply;
    }
}
