package com.example.kafka.consumer.model;

import java.time.Instant;

/**
 * Must match producer's Message structure for JSON deserialization.
 */
public record Message(
        String id,
        String content,
        String sender,
        Instant timestamp
) {}
