package com.example.kafka.consumer.model;

import java.time.Instant;

/**
 * Log entry from Kafka. Must match producer's LogEntry structure.
 */
public record LogEntry(
        String serviceName,
        String level,
        String message,
        Instant timestamp
) {}
