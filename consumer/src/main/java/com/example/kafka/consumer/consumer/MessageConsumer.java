package com.example.kafka.consumer.consumer;

import com.example.kafka.consumer.model.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;

@Component
public class MessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);

    @PostConstruct
    public void init() {
        log.info(">>> MessageConsumer ready - listening on topic 'message-topic' <<<");
    }

    @KafkaListener(
            topics = "message-topic",
            groupId = "message-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(Message message) {
        if (message == null) {
            log.warn(">>> SKIPPED: message failed to deserialize (null) - consumer continues");
            return;
        }
        log.info(">>> RECEIVED message: id={}, content='{}', sender='{}', timestamp={}",
                message.id(),
                message.content(),
                message.sender(),
                message.timestamp());
    }
}
