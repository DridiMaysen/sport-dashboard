package com.sport.dashboard.kafka;

import com.sport.dashboard.model.SportEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class SportEventProducer {

    private final KafkaTemplate<String, SportEvent> kafkaTemplate;
    private final String topic;

    public SportEventProducer(KafkaTemplate<String, SportEvent> kafkaTemplate,
                              @Value("${app.kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    /** La clé = le sport : les événements d'un même sport vont dans la même partition, donc restent ordonnés. */
    public CompletableFuture<SendResult<String, SportEvent>> publish(SportEvent event) {
        return kafkaTemplate.send(topic, event.sport(), event);
    }
}
