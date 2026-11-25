package it.fantalive.scoring_service.domain;

public record ScoreChange(int goals, int assists, int yellowCards, int redCards,
                          double bonus, Double rating) {}