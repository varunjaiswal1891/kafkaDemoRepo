package com.example.kafka.consumer.repository;

import com.example.kafka.consumer.entity.LogEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface LogRepository extends JpaRepository<LogEntity, Long> {
}
