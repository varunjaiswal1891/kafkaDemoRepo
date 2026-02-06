package com.example.kafka.producer.model;

import java.time.Instant;

public record Message(
        String id,
        String content,
        String sender,
        Instant timestamp
) {
    public Message(String content, String sender) {
        this(
                java.util.UUID.randomUUID().toString(),
                content,
                sender,
                Instant.now()
        );
    }
}
