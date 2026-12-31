package com.example.rabbitmq.common;

import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 内存事件总线：汇总所有模式产生的事件，推送给 SSE 订阅者，并保留最近 200 条历史。
 */
@Component
public class EventBus {

    private static final int MAX_HISTORY = 200;

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final Deque<MessageEvent> history = new ConcurrentLinkedDeque<>();

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L);
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        return emitter;
    }

    public void publish(MessageEvent event) {
        history.addLast(event);
        while (history.size() > MAX_HISTORY) {
            history.pollFirst();
        }
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("message-event").data(event));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
            }
        }
    }

    public List<MessageEvent> history() {
        return new ArrayList<>(history);
    }
}
