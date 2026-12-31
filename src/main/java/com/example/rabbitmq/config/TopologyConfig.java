package com.example.rabbitmq.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 启动时向 RabbitMQ 声明全部演示拓扑（交换机、队列、绑定）。
 * 命名集中在此处，各模式的消费者与生产者统一引用这些常量。
 */
@Configuration
public class TopologyConfig {

    // ==================== 1. Hello World ====================
    public static final String HELLO_QUEUE = "demo.hello.queue";

    // ==================== 2. Work Queue ====================
    public static final String WORK_QUEUE = "demo.work.queue";

    // ==================== 3. Publish / Subscribe (fanout) ====================
    public static final String PUBSUB_EXCHANGE = "demo.fanout";
    public static final String PUBSUB_EMAIL_QUEUE = "demo.pubsub.email.queue";
    public static final String PUBSUB_SMS_QUEUE = "demo.pubsub.sms.queue";

    // ==================== 4. Routing (direct) ====================
    public static final String ROUTING_EXCHANGE = "demo.direct";
    public static final String ROUTING_INFO_QUEUE = "demo.routing.info.queue";
    public static final String ROUTING_ERROR_QUEUE = "demo.routing.error.queue";
    public static final String ROUTING_ALL_QUEUE = "demo.routing.all.queue";

    // ==================== 5. Topics (topic) ====================
    public static final String TOPIC_EXCHANGE = "demo.topic";
    public static final String TOPIC_ORDER_QUEUE = "demo.topic.order.queue";
    public static final String TOPIC_PAY_QUEUE = "demo.topic.pay.queue";
    public static final String TOPIC_ALL_QUEUE = "demo.topic.all.queue";

    // ==================== 6. RPC ====================
    public static final String RPC_REQUEST_QUEUE = "demo.rpc.request.queue";

    // ==================== 7. Publisher Confirms / Returns ====================
    public static final String CONFIRMS_EXCHANGE = "demo.confirms";
    public static final String CONFIRMS_QUEUE = "demo.confirms.queue";
    public static final String CONFIRMS_ROUTING_KEY = "confirm.ok";

    // ==================== 8. Delayed Message (TTL + DLX) ====================
    public static final String DELAY_WAIT_QUEUE = "demo.delay.wait.queue";
    public static final String DELAY_DLX = "demo.delay.dlx";
    public static final String DELAY_TARGET_QUEUE = "demo.delay.target.queue";
    public static final String DELAY_FIRE_ROUTING_KEY = "delay.fire";

    // ==================== 9. Dead Letter Queue ====================
    public static final String DL_BUSINESS_EXCHANGE = "demo.dl.business";
    public static final String DL_BUSINESS_QUEUE = "demo.dl.business.queue";
    public static final String DL_BUSINESS_ROUTING_KEY = "dl.business";
    public static final String DL_DLX = "demo.dl.dlx";
    public static final String DL_DEAD_QUEUE = "demo.dl.dead.queue";
    public static final String DL_DEAD_ROUTING_KEY = "dl.dead";

    // ==================== 10. Priority Queue ====================
    public static final String PRIORITY_QUEUE = "demo.priority.queue";

    @Bean
    public Declarables demoTopology() {
        // 1. Hello World：默认交换机按队列名路由
        Queue helloQueue = QueueBuilder.durable(HELLO_QUEUE).build();

        // 2. Work Queue
        Queue workQueue = QueueBuilder.durable(WORK_QUEUE).build();

        // 3. Publish / Subscribe
        FanoutExchange pubsubExchange = new FanoutExchange(PUBSUB_EXCHANGE, true, false);
        Queue pubsubEmailQueue = QueueBuilder.durable(PUBSUB_EMAIL_QUEUE).build();
        Queue pubsubSmsQueue = QueueBuilder.durable(PUBSUB_SMS_QUEUE).build();
        Binding pubsubEmailBinding = BindingBuilder.bind(pubsubEmailQueue).to(pubsubExchange);
        Binding pubsubSmsBinding = BindingBuilder.bind(pubsubSmsQueue).to(pubsubExchange);

        // 4. Routing
        DirectExchange routingExchange = new DirectExchange(ROUTING_EXCHANGE, true, false);
        Queue routingInfoQueue = QueueBuilder.durable(ROUTING_INFO_QUEUE).build();
        Queue routingErrorQueue = QueueBuilder.durable(ROUTING_ERROR_QUEUE).build();
        Queue routingAllQueue = QueueBuilder.durable(ROUTING_ALL_QUEUE).build();
        Binding routingInfoBinding = BindingBuilder.bind(routingInfoQueue).to(routingExchange).with("info");
        Binding routingErrorBinding = BindingBuilder.bind(routingErrorQueue).to(routingExchange).with("error");
        Binding routingAllInfoBinding = BindingBuilder.bind(routingAllQueue).to(routingExchange).with("info");
        Binding routingAllErrorBinding = BindingBuilder.bind(routingAllQueue).to(routingExchange).with("error");
        Binding routingAllWarningBinding = BindingBuilder.bind(routingAllQueue).to(routingExchange).with("warning");

        // 5. Topics
        TopicExchange topicExchange = new TopicExchange(TOPIC_EXCHANGE, true, false);
        Queue topicOrderQueue = QueueBuilder.durable(TOPIC_ORDER_QUEUE).build();
        Queue topicPayQueue = QueueBuilder.durable(TOPIC_PAY_QUEUE).build();
        Queue topicAllQueue = QueueBuilder.durable(TOPIC_ALL_QUEUE).build();
        Binding topicOrderBinding = BindingBuilder.bind(topicOrderQueue).to(topicExchange).with("order.#");
        Binding topicPayBinding = BindingBuilder.bind(topicPayQueue).to(topicExchange).with("*.pay");
        Binding topicAllBinding = BindingBuilder.bind(topicAllQueue).to(topicExchange).with("#");

        // 6. RPC
        Queue rpcRequestQueue = QueueBuilder.durable(RPC_REQUEST_QUEUE).build();

        // 7. Publisher Confirms / Returns
        DirectExchange confirmsExchange = new DirectExchange(CONFIRMS_EXCHANGE, true, false);
        Queue confirmsQueue = QueueBuilder.durable(CONFIRMS_QUEUE).build();
        Binding confirmsBinding = BindingBuilder.bind(confirmsQueue).to(confirmsExchange).with(CONFIRMS_ROUTING_KEY);

        // 8. Delayed Message：等待队列无人消费，消息 TTL 到期后作为死信转发到目标队列
        DirectExchange delayDlx = new DirectExchange(DELAY_DLX, true, false);
        Queue delayWaitQueue = QueueBuilder.durable(DELAY_WAIT_QUEUE)
                .deadLetterExchange(DELAY_DLX)
                .deadLetterRoutingKey(DELAY_FIRE_ROUTING_KEY)
                .build();
        Queue delayTargetQueue = QueueBuilder.durable(DELAY_TARGET_QUEUE).build();
        Binding delayTargetBinding = BindingBuilder.bind(delayTargetQueue).to(delayDlx).with(DELAY_FIRE_ROUTING_KEY);

        // 9. Dead Letter Queue：业务队列消费被拒绝/过期后进入死信交换机
        DirectExchange dlBusinessExchange = new DirectExchange(DL_BUSINESS_EXCHANGE, true, false);
        Queue dlBusinessQueue = QueueBuilder.durable(DL_BUSINESS_QUEUE)
                .deadLetterExchange(DL_DLX)
                .deadLetterRoutingKey(DL_DEAD_ROUTING_KEY)
                .build();
        Binding dlBusinessBinding = BindingBuilder.bind(dlBusinessQueue).to(dlBusinessExchange).with(DL_BUSINESS_ROUTING_KEY);
        DirectExchange dlDlx = new DirectExchange(DL_DLX, true, false);
        Queue dlDeadQueue = QueueBuilder.durable(DL_DEAD_QUEUE).build();
        Binding dlDeadBinding = BindingBuilder.bind(dlDeadQueue).to(dlDlx).with(DL_DEAD_ROUTING_KEY);

        // 10. Priority Queue
        Queue priorityQueue = QueueBuilder.durable(PRIORITY_QUEUE)
                .maxPriority(10)
                .build();

        return new Declarables(
                helloQueue,
                workQueue,
                pubsubExchange, pubsubEmailQueue, pubsubSmsQueue, pubsubEmailBinding, pubsubSmsBinding,
                routingExchange, routingInfoQueue, routingErrorQueue, routingAllQueue,
                routingInfoBinding, routingErrorBinding,
                routingAllInfoBinding, routingAllErrorBinding, routingAllWarningBinding,
                topicExchange, topicOrderQueue, topicPayQueue, topicAllQueue,
                topicOrderBinding, topicPayBinding, topicAllBinding,
                rpcRequestQueue,
                confirmsExchange, confirmsQueue, confirmsBinding,
                delayDlx, delayWaitQueue, delayTargetQueue, delayTargetBinding,
                dlBusinessExchange, dlBusinessQueue, dlBusinessBinding, dlDlx, dlDeadQueue, dlDeadBinding,
                priorityQueue
        );
    }
}
