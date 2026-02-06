package com.example.kafka.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String MESSAGE_TOPIC = "message-topic";
    public static final String APPLICATION_LOGS_TOPIC = "application-logs";

    @Bean
    public NewTopic messageTopic() {
        return TopicBuilder.name(MESSAGE_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic applicationLogsTopic() {
        return TopicBuilder.name(APPLICATION_LOGS_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
