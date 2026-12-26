package com.sport.dashboard.model;

import java.time.Instant;
import java.util.Locale;
import java.util.Objects;

/** Message échangé sur le topic Kafka : l'état d'un match à un instant donné. */
public record SportEvent(
        String sport,
        String matchId,
        String homeTeam,
        String awayTeam,
        int homeScore,
        int awayScore,
        MatchStatus status,
        Instant timestamp) {

    public SportEvent {
        Objects.requireNonNull(sport, "sport obligatoire");
        Objects.requireNonNull(matchId, "matchId obligatoire");
        Objects.requireNonNull(status, "status obligatoire");
        sport = normalize(sport);
        timestamp = timestamp == null ? Instant.now() : timestamp;
    }

    /** "Football", " football " et "FOOTBALL" désignent le même sport. */
    public static String normalize(String sport) {
        return sport.trim().toLowerCase(Locale.ROOT);
    }
}
