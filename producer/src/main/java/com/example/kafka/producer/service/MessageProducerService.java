package com.example.kafka.producer.service;

import com.example.kafka.producer.config.KafkaTopicConfig;
import com.example.kafka.producer.model.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class MessageProducerService {

    private static final Logger log = LoggerFactory.getLogger(MessageProducerService.class);

    private final KafkaTemplate<String, Message> kafkaTemplate;

    public MessageProducerService(KafkaTemplate<String, Message> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(Message message) {
        try {
            SendResult<String, Message> result = kafkaTemplate.send(
                    KafkaTopicConfig.MESSAGE_TOPIC,
                    message.id(),
                    message
            ).get(10, TimeUnit.SECONDS);
            log.info("Sent message [{}] with offset [{}]",
                    message.id(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Send interrupted: " + e.getMessage());
        } catch (ExecutionException | TimeoutException e) {
            log.error("Failed to send message [{}]: {}", message.id(), e.getCause() != null ? e.getCause().getMessage() : e.getMessage());
            throw new RuntimeException("Failed to send message: " + (e.getCause() != null ? e.getCause().getMessage() : e.getMessage()));
        }
    }
}
