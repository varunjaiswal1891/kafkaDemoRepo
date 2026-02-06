package com.example.kafka.producer.controller;

import com.example.kafka.producer.model.LogEntry;
import com.example.kafka.producer.service.LogProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST API for multiple services to publish logs to Kafka.
 * Each service (user-service, order-service, payment-service, etc.) calls this
 * with its service name to publish logs.
 */
@RestController
@RequestMapping("/api/logs")
public class LogController {

    private final LogProducerService logProducerService;

    public LogController(LogProducerService logProducerService) {
        this.logProducerService = logProducerService;
    }

    @PostMapping
    public ResponseEntity<LogEntry> publishLog(@RequestBody LogRequest request) {
        LogEntry logEntry = LogEntry.of(
                request.serviceName(),
                request.level() != null ? request.level() : LogEntry.LEVEL_INFO,
                request.message()
        );
        logProducerService.publishLog(logEntry);
        return ResponseEntity.accepted().body(logEntry);
    }

    public record LogRequest(String serviceName, String level, String message) {}
}
