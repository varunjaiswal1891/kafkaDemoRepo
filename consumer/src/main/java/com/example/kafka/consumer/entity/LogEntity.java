package com.example.kafka.consumer.entity;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "application_logs")
public class LogEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String serviceName;

    @Column(nullable = false, length = 10)
    private String level;

    @Column(nullable = false, length = 2000)
    private String message;

    @Column(nullable = false)
    private Instant timestamp;

    protected LogEntity() {}

    public LogEntity(String serviceName, String level, String message, Instant timestamp) {
        this.serviceName = serviceName;
        this.level = level;
        this.message = message;
        this.timestamp = timestamp;
    }

    public Long getId() { return id; }
    public String getServiceName() { return serviceName; }
    public String getLevel() { return level; }
    public String getMessage() { return message; }
    public Instant getTimestamp() { return timestamp; }
}
