package com.example.rabbitmq.api;

import com.example.rabbitmq.common.PatternSender;
import com.example.rabbitmq.common.PatternType;
import com.example.rabbitmq.common.SendRequest;
import com.example.rabbitmq.common.SendResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * 发送消息入口：按 pattern 分发到对应的 PatternSender 实现。
 */
@RestController
@RequestMapping("/api")
public class MessageController {

    private static final Logger log = LoggerFactory.getLogger(MessageController.class);

    private final Map<PatternType, PatternSender> senders = new EnumMap<>(PatternType.class);

    public MessageController(List<PatternSender> senderList) {
        if (senderList != null) {
            for (PatternSender sender : senderList) {
                if (sender != null && sender.type() != null) {
                    senders.put(sender.type(), sender);
                }
            }
        }
    }

    @PostMapping("/messages")
    public ApiResponse<SendResult> send(@RequestBody SendRequest request) {
        if (request == null || request.getPattern() == null) {
            return ApiResponse.error("pattern 不能为空");
        }
        PatternSender sender = senders.get(request.getPattern());
        if (sender == null) {
            return ApiResponse.error("未找到模式对应的发送器: " + request.getPattern());
        }
        try {
            SendResult result = sender.send(request);
            return ApiResponse.ok(result);
        } catch (Exception e) {
            log.error("发送消息失败 pattern={}", request.getPattern(), e);
            return ApiResponse.error(e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
        }
    }
}
