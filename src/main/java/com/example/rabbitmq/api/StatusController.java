package com.example.rabbitmq.api;

import com.example.rabbitmq.common.ConsumerRegistry;
import com.example.rabbitmq.config.TopologyConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 运行状态查询。
 * Ready / Consumers 通过 RabbitAdmin 走 AMQP passive declare 实时获取（无统计延迟）；
 * Unacked 通过 RabbitMQ Management HTTP API 获取，失败时降级为 0。
 */
@RestController
@RequestMapping("/api")
public class StatusController {

    private static final Logger log = LoggerFactory.getLogger(StatusController.class);

    private static final List<String> DEMO_QUEUES = List.of(
            TopologyConfig.HELLO_QUEUE,
            TopologyConfig.WORK_QUEUE,
            TopologyConfig.PUBSUB_EMAIL_QUEUE,
            TopologyConfig.PUBSUB_SMS_QUEUE,
            TopologyConfig.ROUTING_INFO_QUEUE,
            TopologyConfig.ROUTING_ERROR_QUEUE,
            TopologyConfig.ROUTING_ALL_QUEUE,
            TopologyConfig.TOPIC_ORDER_QUEUE,
            TopologyConfig.TOPIC_PAY_QUEUE,
            TopologyConfig.TOPIC_ALL_QUEUE,
            TopologyConfig.RPC_REQUEST_QUEUE,
            TopologyConfig.CONFIRMS_QUEUE,
            TopologyConfig.DELAY_WAIT_QUEUE,
            TopologyConfig.DELAY_TARGET_QUEUE,
            TopologyConfig.DL_BUSINESS_QUEUE,
            TopologyConfig.DL_DEAD_QUEUE,
            TopologyConfig.PRIORITY_QUEUE
    );

    private final ConsumerRegistry consumerRegistry;
    private final AmqpAdmin amqpAdmin;
    private final ObjectMapper objectMapper;
    private final RestClient managementClient;
    private final String managementUrl;
    private volatile long lastWarnAt = 0L;

    public StatusController(ConsumerRegistry consumerRegistry,
                            ObjectProvider<AmqpAdmin> amqpAdminProvider,
                            ObjectMapper objectMapper,
                            @Value("${rabbitmq.demo.management-url:http://localhost:15672}") String managementUrl,
                            @Value("${spring.rabbitmq.username:guest}") String username,
                            @Value("${spring.rabbitmq.password:guest}") String password) {
        this.consumerRegistry = consumerRegistry;
        this.amqpAdmin = amqpAdminProvider.getIfAvailable();
        this.objectMapper = objectMapper;
        this.managementUrl = managementUrl;
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofSeconds(2));
        factory.setReadTimeout(Duration.ofSeconds(2));
        this.managementClient = RestClient.builder()
                .requestFactory(factory)
                .defaultHeaders(headers -> headers.setBasicAuth(username, password))
                .build();
    }

    @GetMapping("/status")
    public ApiResponse<Map<String, Object>> status() {
        Map<String, Long> unackedMap = fetchUnackedFromManagement();
        boolean managementOk = unackedMap != null;

        List<QueueStat> queues = new ArrayList<>();
        for (String name : DEMO_QUEUES) {
            if (amqpAdmin != null) {
                QueueInformation info = adminInfo(name);
                long ready = info == null ? 0L : info.getMessageCount();
                long consumers = info == null ? 0L : info.getConsumerCount();
                long unacked = managementOk ? unackedMap.getOrDefault(name, 0L) : 0L;
                queues.add(new QueueStat(name, ready, unacked, consumers));
            } else if (managementOk) {
                queues.add(new QueueStat(name, 0L, unackedMap.getOrDefault(name, 0L), 0L));
            } else {
                queues.add(new QueueStat(name, 0L, 0L, 0L));
            }
        }

        List<ConsumerStat> consumers = new ArrayList<>();
        for (ConsumerRegistry.ConsumerInfo info : consumerRegistry.list()) {
            consumers.add(new ConsumerStat(info.pattern, info.name, info.running));
        }

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("queues", queues);
        data.put("consumers", consumers);
        return ApiResponse.ok(data);
    }

    private QueueInformation adminInfo(String name) {
        try {
            return amqpAdmin.getQueueInfo(name);
        } catch (Exception e) {
            log.warn("AmqpAdmin.getQueueInfo 失败 queue={}: {}", name, e.getMessage());
            return null;
        }
    }

    /**
     * 从 Management API 读取各 demo 队列的 unacked 数量；失败返回 null。
     */
    private Map<String, Long> fetchUnackedFromManagement() {
        try {
            String raw = managementClient.get()
                    .uri(URI.create(managementUrl + "/api/queues/%2F"))
                    .retrieve()
                    .body(String.class);
            JsonNode body = raw == null ? null : objectMapper.readTree(raw);
            if (body == null || !body.isArray()) {
                throw new IllegalStateException("Management API 返回非队列数组");
            }
            Map<String, Long> result = new HashMap<>();
            for (JsonNode node : body) {
                String name = node.path("name").asText("");
                if (name.startsWith("demo.")) {
                    result.put(name, node.path("messages_unacknowledged").asLong(0));
                }
            }
            return result;
        } catch (Exception e) {
            long now = System.currentTimeMillis();
            if (now - lastWarnAt > 10_000L) {
                lastWarnAt = now;
                log.warn("RabbitMQ Management API 不可用，unacked 指标降级为 0: {}", e.getMessage());
            }
            return null;
        }
    }

    public record QueueStat(String name, long ready, long unacked, long consumers) {
    }

    public record ConsumerStat(String pattern, String name, boolean running) {
    }
}
