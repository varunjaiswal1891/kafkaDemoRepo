package com.example.kafka.producer.controller;

import com.example.kafka.producer.model.Message;
import com.example.kafka.producer.service.MessageProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessageProducerService messageProducerService;

    public MessageController(MessageProducerService messageProducerService) {
        this.messageProducerService = messageProducerService;
    }

    @PostMapping
    public ResponseEntity<Message> sendMessage(@RequestBody SendMessageRequest request) {
        Message message = new Message(request.content(), request.sender());
        messageProducerService.sendMessage(message);
        return ResponseEntity.accepted().body(message);
    }

    public record SendMessageRequest(String content, String sender) {}
}
