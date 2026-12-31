package com.example.rabbitmq.api;

import com.example.rabbitmq.config.TopologyConfig;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 拓扑元数据：为看板提供 10 种模式的节点、连线与发送表单字段定义。
 */
@RestController
@RequestMapping("/api")
public class TopologyController {

    private static final String PRODUCER_ID = "producer";

    private final List<PatternMeta> patterns = buildPatterns();

    @GetMapping("/topology")
    public ApiResponse<Map<String, Object>> topology() {
        return ApiResponse.ok(Map.of("patterns", patterns));
    }

    private static List<PatternMeta> buildPatterns() {
        List<PatternMeta> list = new ArrayList<>();

        // 1. Hello World
        {
            String q = TopologyConfig.HELLO_QUEUE;
            list.add(new PatternMeta(
                    "HELLO_WORLD",
                    "Hello World 简单队列",
                    "生产者把消息直接发送到队列，单一消费者顺序消费。",
                    List.of(producer(), queue(q), consumer("hello-consumer")),
                    List.of(edge(PRODUCER_ID, qid(q), q), edge(qid(q), cid("hello-consumer"), "")),
                    new Form(List.of(), null, "hello rabbitmq", true, false, false, false, false, false)));
        }

        // 2. Work Queue
        {
            String q = TopologyConfig.WORK_QUEUE;
            String w1 = "worker-1", w2 = "worker-2", w3 = "worker-3";
            list.add(new PatternMeta(
                    "WORK_QUEUE",
                    "Work Queue 工作队列",
                    "多个 worker 竞争消费同一队列，消息在消费者间轮询分发。",
                    List.of(producer(), queue(q), consumer(w1), consumer(w2), consumer(w3)),
                    List.of(
                            edge(PRODUCER_ID, qid(q), q),
                            edge(qid(q), cid(w1), ""),
                            edge(qid(q), cid(w2), ""),
                            edge(qid(q), cid(w3), "")),
                    new Form(List.of(), null, "task", true, false, false, false, false, false)));
        }

        // 3. Publish / Subscribe
        {
            String ex = TopologyConfig.PUBSUB_EXCHANGE;
            String qEmail = TopologyConfig.PUBSUB_EMAIL_QUEUE;
            String qSms = TopologyConfig.PUBSUB_SMS_QUEUE;
            list.add(new PatternMeta(
                    "PUB_SUB",
                    "Publish/Subscribe 发布订阅",
                    "fanout 交换机忽略路由键，把消息广播到所有绑定的队列。",
                    List.of(
                            producer(),
                            exchange("exchange", ex),
                            queue(qEmail), queue(qSms),
                            consumer("email-consumer"), consumer("sms-consumer")),
                    List.of(
                            edge(PRODUCER_ID, "exchange", ""),
                            edge("exchange", qid(qEmail), ""),
                            edge("exchange", qid(qSms), ""),
                            edge(qid(qEmail), cid("email-consumer"), ""),
                            edge(qid(qSms), cid("sms-consumer"), "")),
                    new Form(List.of(), null, "hello pubsub", false, false, false, false, false, false)));
        }

        // 4. Routing
        {
            String ex = TopologyConfig.ROUTING_EXCHANGE;
            String qInfo = TopologyConfig.ROUTING_INFO_QUEUE;
            String qError = TopologyConfig.ROUTING_ERROR_QUEUE;
            String qAll = TopologyConfig.ROUTING_ALL_QUEUE;
            list.add(new PatternMeta(
                    "ROUTING",
                    "Routing 路由",
                    "direct 交换机按 routingKey 精确匹配绑定键，把消息路由到对应队列。",
                    List.of(
                            producer(),
                            exchange("exchange", ex),
                            queue(qInfo), queue(qError), queue(qAll),
                            consumer("info-consumer"), consumer("error-consumer"), consumer("all-consumer")),
                    List.of(
                            edge(PRODUCER_ID, "exchange", ""),
                            edge("exchange", qid(qInfo), "info"),
                            edge("exchange", qid(qError), "error"),
                            edge("exchange", qid(qAll), "info / error / warning"),
                            edge(qid(qInfo), cid("info-consumer"), ""),
                            edge(qid(qError), cid("error-consumer"), ""),
                            edge(qid(qAll), cid("all-consumer"), "")),
                    new Form(List.of("info", "error", "warning"), "info", "hello routing",
                            true, false, false, false, false, false)));
        }

        // 5. Topics
        {
            String ex = TopologyConfig.TOPIC_EXCHANGE;
            String qOrder = TopologyConfig.TOPIC_ORDER_QUEUE;
            String qPay = TopologyConfig.TOPIC_PAY_QUEUE;
            String qAll = TopologyConfig.TOPIC_ALL_QUEUE;
            list.add(new PatternMeta(
                    "TOPICS",
                    "Topics 主题",
                    "topic 交换机按通配符模式（* 匹配一个词、# 匹配多个词）匹配 routingKey。",
                    List.of(
                            producer(),
                            exchange("exchange", ex),
                            queue(qOrder), queue(qPay), queue(qAll),
                            consumer("order-consumer"), consumer("pay-consumer"), consumer("topic-all-consumer")),
                    List.of(
                            edge(PRODUCER_ID, "exchange", ""),
                            edge("exchange", qid(qOrder), "order.#"),
                            edge("exchange", qid(qPay), "*.pay"),
                            edge("exchange", qid(qAll), "#"),
                            edge(qid(qOrder), cid("order-consumer"), ""),
                            edge(qid(qPay), cid("pay-consumer"), ""),
                            edge(qid(qAll), cid("topic-all-consumer"), "")),
                    new Form(List.of("order.pay.success", "user.pay", "order.create", "user.register"),
                            "order.pay.success", "hello topics", true, false, false, false, false, false)));
        }

        // 6. RPC
        {
            String q = TopologyConfig.RPC_REQUEST_QUEUE;
            list.add(new PatternMeta(
                    "RPC",
                    "RPC 请求响应",
                    "客户端把请求发到请求队列，服务端处理完成后通过 replyTo 返回响应。",
                    List.of(producer(), queue(q), consumer("rpc-server")),
                    List.of(
                            edge(PRODUCER_ID, qid(q), q),
                            edge(qid(q), cid("rpc-server"), ""),
                            edge(cid("rpc-server"), PRODUCER_ID, "reply")),
                    new Form(List.of(), null, "hello rpc", false, false, false, false, false, true)));
        }

        // 7. Publisher Confirms
        {
            String ex = TopologyConfig.CONFIRMS_EXCHANGE;
            String q = TopologyConfig.CONFIRMS_QUEUE;
            list.add(new PatternMeta(
                    "CONFIRMS",
                    "Publisher Confirms 可靠投递",
                    "开启 confirm 与 mandatory return，观察正常路由 ack 与无法路由退回。",
                    List.of(producer(), exchange("exchange", ex), queue(q), consumer("confirms-consumer")),
                    List.of(
                            edge(PRODUCER_ID, "exchange", ""),
                            edge("exchange", qid(q), "confirm.ok"),
                            edge(qid(q), cid("confirms-consumer"), "")),
                    new Form(List.of(), null, "hello confirms", true, false, false, true, false, false)));
        }

        // 8. Delayed Message
        {
            String qWait = TopologyConfig.DELAY_WAIT_QUEUE;
            String dlx = TopologyConfig.DELAY_DLX;
            String qTarget = TopologyConfig.DELAY_TARGET_QUEUE;
            list.add(new PatternMeta(
                    "DELAYED",
                    "Delayed 延迟消息",
                    "消息先进入无消费者的等待队列，TTL 到期后作为死信经 DLX 转入目标队列被消费。",
                    List.of(
                            producer(),
                            queue(qWait),
                            exchange("dlx", dlx),
                            queue(qTarget),
                            consumer("delay-consumer")),
                    List.of(
                            edge(PRODUCER_ID, qid(qWait), "等待队列(无消费者)"),
                            edge(qid(qWait), "dlx", "TTL 到期→死信"),
                            edge("dlx", qid(qTarget), "delay.fire"),
                            edge(qid(qTarget), cid("delay-consumer"), "")),
                    new Form(List.of(), null, "hello delayed", false, false, true, false, false, false)));
        }

        // 9. Dead Letter Queue
        {
            String exBiz = TopologyConfig.DL_BUSINESS_EXCHANGE;
            String qBiz = TopologyConfig.DL_BUSINESS_QUEUE;
            String dlx = TopologyConfig.DL_DLX;
            String qDead = TopologyConfig.DL_DEAD_QUEUE;
            list.add(new PatternMeta(
                    "DEAD_LETTER",
                    "Dead Letter 死信队列",
                    "业务队列消费被拒绝或过期的消息进入死信交换机，由死信消费者处理。",
                    List.of(
                            producer(),
                            exchange("exchange", exBiz),
                            queue(qBiz),
                            consumer("dl-business-consumer"),
                            exchange("dlx", dlx),
                            queue(qDead),
                            consumer("dl-dead-consumer")),
                    List.of(
                            edge(PRODUCER_ID, "exchange", ""),
                            edge("exchange", qid(qBiz), "dl.business"),
                            edge(qid(qBiz), cid("dl-business-consumer"), ""),
                            edge(qid(qBiz), "dlx", "nack → 死信"),
                            edge("dlx", qid(qDead), "dl.dead"),
                            edge(qid(qDead), cid("dl-dead-consumer"), "")),
                    new Form(List.of(), null, "hello dead letter", true, false, false, false, true, false)));
        }

        // 10. Priority Queue
        {
            String q = TopologyConfig.PRIORITY_QUEUE;
            list.add(new PatternMeta(
                    "PRIORITY",
                    "Priority 优先级队列",
                    "带优先级的消息在队列中按优先级从高到低优先被消费。",
                    List.of(producer(), queue(q), consumer("priority-consumer")),
                    List.of(
                            edge(PRODUCER_ID, qid(q), q),
                            edge(qid(q), cid("priority-consumer"), "")),
                    new Form(List.of(), null, "task", true, true, false, false, false, false)));
        }

        return list;
    }

    private static Node producer() {
        return new Node(PRODUCER_ID, "producer", "producer", "生产者");
    }

    private static Node exchange(String id, String name) {
        return new Node(id, "exchange", name, name);
    }

    private static Node queue(String queueName) {
        return new Node(qid(queueName), "queue", queueName, queueName);
    }

    private static Node consumer(String consumerName) {
        return new Node(cid(consumerName), "consumer", consumerName, consumerName);
    }

    private static String qid(String queueName) {
        return "q:" + queueName;
    }

    private static String cid(String consumerName) {
        return "c:" + consumerName;
    }

    private static Edge edge(String from, String to, String label) {
        return new Edge(from, to, label);
    }

    public record Node(String id, String kind, String name, String label) {
    }

    public record Edge(String from, String to, String label) {
    }

    public record Form(List<String> routingKeyOptions,
                       String defaultRoutingKey,
                       String defaultPayload,
                       boolean showCount,
                       boolean showPriority,
                       boolean showDelay,
                       boolean showScenario,
                       boolean showTrigger,
                       boolean rpc) {
    }

    public record PatternMeta(String type,
                              String title,
                              String description,
                              List<Node> nodes,
                              List<Edge> edges,
                              Form form) {
    }
}
