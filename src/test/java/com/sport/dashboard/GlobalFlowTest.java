package com.sport.dashboard;

import com.sport.dashboard.grpc.DashboardGrpcService;
import com.sport.dashboard.grpc.proto.DashboardRequest;
import com.sport.dashboard.grpc.proto.DashboardResponse;
import com.sport.dashboard.grpc.proto.MatchStatusProto;
import com.sport.dashboard.grpc.proto.PublishEventResponse;
import com.sport.dashboard.grpc.proto.SportEventMessage;
import com.sport.dashboard.model.Dashboard;
import com.sport.dashboard.model.MatchStatus;
import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.web.DashboardController;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = "sports-events",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class GlobalFlowTest {

    @Autowired
    DashboardController restController;

    @Autowired
    DashboardGrpcService grpcService;

    @Test
    void fullFlowRestKafkaGrpcWorks() {
        // 1. Publication REST (match terminé)
        var restResp = restController.publishEvent(
                new SportEvent("Football", "g1", "Esperance", "Club Africain",
                        2, 1, MatchStatus.FINISHED, null));
        assertThat(restResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        // 2. Publication gRPC (match en direct avec nom non normalisé)
        SportEventMessage grpcEvent = SportEventMessage.newBuilder()
                .setSport("  FOOTBALL ")
                .setMatchId("g2")
                .setHomeTeam("Etoile")
                .setAwayTeam("CSS")
                .setHomeScore(1)
                .setAwayScore(0)
                .setStatus(MatchStatusProto.LIVE)
                .build();

        AtomicReference<PublishEventResponse> pubRef = new AtomicReference<>();
        grpcService.publishEvent(grpcEvent, observer(pubRef));
        assertThat(pubRef.get().getAccepted()).isTrue();

        // 3. Vérification asynchrone REST + gRPC après consommation Kafka
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            Dashboard d = restController.getDashboard("football");
            assertThat(d.totalMatches()).isEqualTo(2);
            assertThat(d.liveMatches()).isEqualTo(1);
            assertThat(d.finishedMatches()).isEqualTo(1);
            assertThat(d.totalScore()).isEqualTo(4);
            assertThat(d.standings()).hasSize(2);
            assertThat(d.standings().getFirst().team()).isEqualTo("Esperance");
            assertThat(d.standings().getFirst().points()).isEqualTo(3);

            AtomicReference<DashboardResponse> grpcRef = new AtomicReference<>();
            grpcService.getDashboard(
                    DashboardRequest.newBuilder().setSport("football").build(),
                    observer(grpcRef));
            assertThat(grpcRef.get().getTotalMatches()).isEqualTo(2);
            assertThat(grpcRef.get().getStandings(0).getTeam()).isEqualTo("Esperance");
        });
    }

    private static <T> StreamObserver<T> observer(AtomicReference<T> ref) {
        return new StreamObserver<>() {
            @Override public void onNext(T value) { ref.set(value); }
            @Override public void onError(Throwable t) { throw new AssertionError(t); }
            @Override public void onCompleted() {}
        };
    }
}