package com.sport.dashboard.grpc;

import com.sport.dashboard.grpc.proto.DashboardRequest;
import com.sport.dashboard.grpc.proto.DashboardResponse;
import com.sport.dashboard.grpc.proto.DashboardServiceGrpc;
import com.sport.dashboard.grpc.proto.MatchStatusProto;
import com.sport.dashboard.grpc.proto.PublishEventResponse;
import com.sport.dashboard.grpc.proto.SportEventMessage;
import com.sport.dashboard.grpc.proto.StandingMessage;
import com.sport.dashboard.kafka.SportEventProducer;
import com.sport.dashboard.model.Dashboard;
import com.sport.dashboard.model.MatchStatus;
import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.model.Standing;
import com.sport.dashboard.service.DashboardStore;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;

@GrpcService
public class DashboardGrpcService extends DashboardServiceGrpc.DashboardServiceImplBase {

    private final DashboardStore store;
    private final SportEventProducer producer;

    public DashboardGrpcService(DashboardStore store, SportEventProducer producer) {
        this.store = store;
        this.producer = producer;
    }

    @Override
    public void getDashboard(DashboardRequest request, StreamObserver<DashboardResponse> responseObserver) {
        if (request.getSport().isBlank()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("sport obligatoire")
                    .asRuntimeException());
            return;
        }

        Dashboard dashboard = store.getDashboard(request.getSport());
        DashboardResponse.Builder response = DashboardResponse.newBuilder()
                .setSport(dashboard.sport())
                .setTotalMatches(dashboard.totalMatches())
                .setLiveMatches(dashboard.liveMatches())
                .setFinishedMatches(dashboard.finishedMatches())
                .setTotalScore(dashboard.totalScore());

        dashboard.matches().stream().map(DashboardGrpcService::toProto).forEach(response::addMatches);
        dashboard.standings().stream().map(DashboardGrpcService::toProto).forEach(response::addStandings);

        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void publishEvent(SportEventMessage request, StreamObserver<PublishEventResponse> responseObserver) {
        MatchStatus status = switch (request.getStatus()) {
            case SCHEDULED -> MatchStatus.SCHEDULED;
            case LIVE -> MatchStatus.LIVE;
            case FINISHED -> MatchStatus.FINISHED;
            default -> {
                responseObserver.onError(Status.INVALID_ARGUMENT
                        .withDescription("status invalide")
                        .asRuntimeException());
                yield null;
            }
        };
        if (status == null) {
            return;
        }

        Instant timestamp = request.getTimestamp().isBlank() ? null : Instant.parse(request.getTimestamp());
        SportEvent event = new SportEvent(
                request.getSport(),
                request.getMatchId(),
                request.getHomeTeam().isBlank() ? null : request.getHomeTeam(),
                request.getAwayTeam().isBlank() ? null : request.getAwayTeam(),
                request.getHomeScore(),
                request.getAwayScore(),
                status,
                timestamp);

        producer.publish(event);
        responseObserver.onNext(PublishEventResponse.newBuilder().setAccepted(true).build());
        responseObserver.onCompleted();
    }

    private static SportEventMessage toProto(SportEvent match) {
        return SportEventMessage.newBuilder()
                .setSport(match.sport())
                .setMatchId(match.matchId())
                .setHomeTeam(match.homeTeam() == null ? "" : match.homeTeam())
                .setAwayTeam(match.awayTeam() == null ? "" : match.awayTeam())
                .setHomeScore(match.homeScore())
                .setAwayScore(match.awayScore())
                .setStatus(toProto(match.status()))
                .setTimestamp(match.timestamp().toString())
                .build();
    }

    private static StandingMessage toProto(Standing s) {
        return StandingMessage.newBuilder()
                .setTeam(s.team())
                .setPlayed(s.played())
                .setWins(s.wins())
                .setDraws(s.draws())
                .setLosses(s.losses())
                .setScored(s.scored())
                .setConceded(s.conceded())
                .setPoints(s.points())
                .build();
    }

    private static MatchStatusProto toProto(MatchStatus status) {
        return switch (status) {
            case SCHEDULED -> MatchStatusProto.SCHEDULED;
            case LIVE -> MatchStatusProto.LIVE;
            case FINISHED -> MatchStatusProto.FINISHED;
        };
    }
}