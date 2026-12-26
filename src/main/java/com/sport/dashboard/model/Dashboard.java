package com.sport.dashboard.model;

import java.util.List;

/** Vue d'un sport, à exposer en REST et en gRPC. */
public record Dashboard(
        String sport,
        int totalMatches,
        int liveMatches,
        int finishedMatches,
        List<SportEvent> matches,
        int totalScore,
        List<Standing> standings) {
}
