package com.example.rabbitmq.api;

import com.example.rabbitmq.common.ConsumerRegistry;
import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEvent;
import com.example.rabbitmq.common.PatternType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 消费者启停接口：POST /api/consumers/{pattern}/{name}/start|stop。
 */
@RestController
@RequestMapping("/api")
public class ConsumerController {

    private final ConsumerRegistry consumerRegistry;
    private final EventBus eventBus;

    public ConsumerController(ConsumerRegistry consumerRegistry, EventBus eventBus) {
        this.consumerRegistry = consumerRegistry;
        this.eventBus = eventBus;
    }

    @PostMapping("/consumers/{pattern}/{name}/start")
    public ApiResponse<Map<String, Object>> start(@PathVariable String pattern, @PathVariable String name) {
        return toggle(pattern, name, true);
    }

    @PostMapping("/consumers/{pattern}/{name}/stop")
    public ApiResponse<Map<String, Object>> stop(@PathVariable String pattern, @PathVariable String name) {
        return toggle(pattern, name, false);
    }

    private ApiResponse<Map<String, Object>> toggle(String pattern, String name, boolean running) {
        PatternType type;
        try {
            type = PatternType.valueOf(pattern);
        } catch (IllegalArgumentException e) {
            return ApiResponse.error(404, "未知模式: " + pattern);
        }
        if (!consumerRegistry.exists(pattern, name)) {
            return ApiResponse.error(404, "消费者不存在: " + pattern + "/" + name);
        }
        if (!consumerRegistry.setRunning(pattern, name, running)) {
            return ApiResponse.error(404, "消费者不存在: " + pattern + "/" + name);
        }

        MessageEvent event = MessageEvent.of("consumerState", null, type)
                .consumerName(name)
                .running(running)
                .detail((running ? "消费者已启动: " : "消费者已停止: ") + pattern + "/" + name);
        eventBus.publish(event);

        Map<String, Object> data = new LinkedHashMap<>();
        data.put("pattern", pattern);
        data.put("name", name);
        data.put("running", running);
        return ApiResponse.ok(data);
    }
}
