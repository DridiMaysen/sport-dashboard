package com.sport.dashboard;

import com.sport.dashboard.kafka.SportEventProducer;
import com.sport.dashboard.model.MatchStatus;
import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.service.DashboardStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Utilise un broker Kafka embarqué : aucun Docker nécessaire. */
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = "sports-events",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaFlowTest {

    @Autowired
    SportEventProducer producer;

    @Autowired
    DashboardStore store;

    @Test
    void publishedEventAppearsInTheSportDashboard() {
        producer.publish(new SportEvent("Football", "m1", "Esperance", "Club Africain",
                1, 0, MatchStatus.LIVE, null));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            assertThat(store.getDashboard("football").liveMatches()).isEqualTo(1);
            assertThat(store.getDashboard("tennis").totalMatches()).isZero();
        });
    }
}
