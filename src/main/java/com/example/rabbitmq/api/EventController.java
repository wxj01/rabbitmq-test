package com.example.rabbitmq.api;

import com.example.rabbitmq.common.EventBus;
import com.example.rabbitmq.common.MessageEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

/**
 * SSE 事件流：连接建立时先回放历史事件，之后实时推送新事件。
 */
@RestController
@RequestMapping("/api")
public class EventController {

    private static final Logger log = LoggerFactory.getLogger(EventController.class);

    private final EventBus eventBus;

    public EventController(EventBus eventBus) {
        this.eventBus = eventBus;
    }

    @GetMapping(value = "/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter events() {
        SseEmitter emitter = eventBus.subscribe();
        List<MessageEvent> history = eventBus.history();
        for (MessageEvent event : history) {
            try {
                emitter.send(SseEmitter.event().name("message-event").data(event));
            } catch (Exception e) {
                log.warn("回放历史事件失败，终止本次回放: {}", e.getMessage());
                break;
            }
        }
        return emitter;
    }

    @GetMapping("/events/history")
    public ApiResponse<List<MessageEvent>> history() {
        return ApiResponse.ok(eventBus.history());
    }
}
