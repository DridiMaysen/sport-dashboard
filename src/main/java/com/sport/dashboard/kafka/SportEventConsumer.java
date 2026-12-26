package com.sport.dashboard.kafka;

import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.service.DashboardStore;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class SportEventConsumer extends AbstractConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(SportEventConsumer.class);

    private final DashboardStore store;

    public SportEventConsumer(DashboardStore store) {
        this.store = store;
    }

    /** Le store est en mémoire : on relit les messages conservés par Kafka pour le reconstruire. */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);
        callback.seekToBeginning(assignments.keySet());
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void onEvent(SportEvent event) {
        log.info("Reçu : {}", event);
        store.apply(event);
        log.info("Dashboard : {}", store.getDashboard(event.sport()));
    }
}
