package com.example.kafka.producer.service;

import com.example.kafka.producer.config.KafkaTopicConfig;
import com.example.kafka.producer.model.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class LogProducerService {

    private static final Logger log = LoggerFactory.getLogger(LogProducerService.class);

    private final KafkaTemplate<String, LogEntry> logKafkaTemplate;

    public LogProducerService(KafkaTemplate<String, LogEntry> logKafkaTemplate) {
        this.logKafkaTemplate = logKafkaTemplate;
    }

    public void publishLog(LogEntry logEntry) {
        try {
            // Use null key for round-robin partitioning - ensures even distribution across partitions
            // so all services (user, order, payment) are consumed regardless of partition assignment
            SendResult<String, LogEntry> result = logKafkaTemplate.send(
                    KafkaTopicConfig.APPLICATION_LOGS_TOPIC,
                    null,
                    logEntry
            ).get(10, TimeUnit.SECONDS);
            log.info("Published log from [{}] level={} offset={}",
                    logEntry.serviceName(),
                    logEntry.level(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Publish interrupted: " + e.getMessage());
        } catch (ExecutionException | TimeoutException e) {
            log.error("Failed to publish log from [{}]: {}", logEntry.serviceName(),
                    e.getCause() != null ? e.getCause().getMessage() : e.getMessage());
            throw new RuntimeException("Failed to publish log: " + (e.getCause() != null ? e.getCause().getMessage() : e.getMessage()));
        }
    }
}
