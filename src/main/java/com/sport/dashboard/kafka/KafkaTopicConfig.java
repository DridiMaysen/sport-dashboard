package com.sport.dashboard.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic sportsTopic(@Value("${app.kafka.topic}") String topic) {
        // 3 partitions ; 1 seul réplica car le cluster local n'a qu'un broker
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}
