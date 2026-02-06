package com.example.kafka.consumer.consumer;

import com.example.kafka.consumer.model.LogEntry;
import com.example.kafka.consumer.service.LogWriterService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;

@Component
public class LogConsumer {

    private static final Logger log = LoggerFactory.getLogger(LogConsumer.class);

    private final LogWriterService logWriterService;

    public LogConsumer(LogWriterService logWriterService) {
        this.logWriterService = logWriterService;
    }

    @PostConstruct
    public void init() {
        log.info(">>> LogConsumer ready - listening on topic 'application-logs' (writes to file + DB) <<<");
    }

    @KafkaListener(
            topics = "application-logs",
            groupId = "log-aggregator-group",
            containerFactory = "logEntryListenerContainerFactory"
    )
    public void consume(LogEntry entry) {
        if (entry == null) {
            log.warn(">>> SKIPPED: log entry failed to deserialize - consumer continues");
            return;
        }
        String msg = entry.message() != null ? entry.message() : "";
        log.info(">>> RECEIVED log: service={}, level={}, message='{}'",
                entry.serviceName(),
                entry.level(),
                msg.length() > 50 ? msg.substring(0, 50) + "..." : msg);

        logWriterService.write(entry);
    }
}
