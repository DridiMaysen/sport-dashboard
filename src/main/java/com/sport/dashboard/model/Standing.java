package com.sport.dashboard.model;

/** Une ligne du classement. */
public record Standing(
        String team,
        int played,
        int wins,
        int draws,
        int losses,
        int scored,
        int conceded,
        int points) {
}
