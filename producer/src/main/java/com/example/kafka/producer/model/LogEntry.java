package com.example.kafka.producer.model;

import java.time.Instant;

/**
 * Log entry published by multiple services to Kafka.
 */
public record LogEntry(
        String serviceName,
        String level,
        String message,
        Instant timestamp
) {
    public static final String LEVEL_INFO = "INFO";
    public static final String LEVEL_WARN = "WARN";
    public static final String LEVEL_ERROR = "ERROR";

    public static LogEntry of(String serviceName, String level, String message) {
        return new LogEntry(serviceName, level, message, Instant.now());
    }
}
