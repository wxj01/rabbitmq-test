package com.example.rabbitmq.common;

import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 消费者（监听容器）注册与启停控制。
 * 约定 @RabbitListener 的 id 形如 "PATTERN:consumerName"，例如 "WORK_QUEUE:worker-1"。
 */
@Component
public class ConsumerRegistry {

    private final RabbitListenerEndpointRegistry endpointRegistry;

    public ConsumerRegistry(RabbitListenerEndpointRegistry endpointRegistry) {
        this.endpointRegistry = endpointRegistry;
    }

    public List<ConsumerInfo> list() {
        List<ConsumerInfo> result = new ArrayList<>();
        for (MessageListenerContainer container : endpointRegistry.getListenerContainers()) {
            String id = container instanceof AbstractMessageListenerContainer abstractContainer
                    ? abstractContainer.getListenerId()
                    : null;
            if (id == null || !id.contains(":")) {
                continue;
            }
            String[] parts = id.split(":", 2);
            result.add(new ConsumerInfo(parts[0], parts[1], container.isRunning()));
        }
        result.sort(Comparator.comparing((ConsumerInfo c) -> c.pattern).thenComparing(c -> c.name));
        return result;
    }

    public boolean setRunning(String pattern, String name, boolean running) {
        String id = pattern + ":" + name;
        MessageListenerContainer container = endpointRegistry.getListenerContainer(id);
        if (container == null) {
            return false;
        }
        if (running) {
            container.start();
        } else {
            container.stop();
        }
        return true;
    }

    public boolean exists(String pattern, String name) {
        return endpointRegistry.getListenerContainer(pattern + ":" + name) != null;
    }

    public static class ConsumerInfo {
        public String pattern;
        public String name;
        public boolean running;

        public ConsumerInfo(String pattern, String name, boolean running) {
            this.pattern = pattern;
            this.name = name;
            this.running = running;
        }
    }
}
