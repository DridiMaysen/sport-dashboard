package com.sport.dashboard.service;

import com.sport.dashboard.model.Dashboard;
import com.sport.dashboard.model.MatchStatus;
import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.model.Standing;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Garde en mémoire le dernier état connu de chaque match, classé par sport. */
@Component
public class DashboardStore {

    private final Map<String, Map<String, SportEvent>> matchesBySport = new ConcurrentHashMap<>();

    public void apply(SportEvent event) {
        matchesBySport
                .computeIfAbsent(event.sport(), sport -> new ConcurrentHashMap<>())
                .put(event.matchId(), event);
    }

    public Dashboard getDashboard(String sport) {
        String key = SportEvent.normalize(sport);
        List<SportEvent> matches = matchesBySport.getOrDefault(key, Map.of()).values().stream()
                .sorted(Comparator.comparing(SportEvent::matchId))
                .toList();
        return new Dashboard(
                key,
                matches.size(),
                count(matches, MatchStatus.LIVE),
                count(matches, MatchStatus.FINISHED),
                matches,
                matches.stream().mapToInt(m -> m.homeScore() + m.awayScore()).sum(),
                standings(key, matches));
    }

    /** Seuls les matchs terminés comptent dans le classement. */
    private static List<Standing> standings(String sport, List<SportEvent> matches) {
        Map<String, Standing> table = new HashMap<>();
        for (SportEvent match : matches) {
            if (match.status() != MatchStatus.FINISHED
                    || match.homeTeam() == null || match.awayTeam() == null) {
                continue;
            }
            addResult(table, sport, match.homeTeam(), match.homeScore(), match.awayScore());
            addResult(table, sport, match.awayTeam(), match.awayScore(), match.homeScore());
        }
        List<Standing> result = new ArrayList<>(table.values());
        result.sort(Comparator.comparingInt(Standing::points).reversed()
                .thenComparing(Comparator.<Standing>comparingInt(t -> t.scored() - t.conceded()).reversed())
                .thenComparing(Standing::team));
        return List.copyOf(result);
    }

    /** Règle simplifiée : football 3 points la victoire et 1 le nul ; autres sports 1 point la victoire. */
    private static void addResult(Map<String, Standing> table, String sport,
                                  String team, int scored, int conceded) {
        boolean football = sport.equals("football");
        int win = scored > conceded ? 1 : 0;
        int draw = scored == conceded ? 1 : 0;
        int loss = scored < conceded ? 1 : 0;
        int points = football ? 3 * win + draw : win;
        table.merge(team,
                new Standing(team, 1, win, draw, loss, scored, conceded, points),
                (a, b) -> new Standing(team, a.played() + b.played(), a.wins() + b.wins(),
                        a.draws() + b.draws(), a.losses() + b.losses(), a.scored() + b.scored(),
                        a.conceded() + b.conceded(), a.points() + b.points()));
    }

    private static int count(List<SportEvent> matches, MatchStatus status) {
        return (int) matches.stream().filter(match -> match.status() == status).count();
    }
}
