package it.fantalive.league_service.service;

import it.fantalive.league_service.config.KafkaTopicConfig;
import it.fantalive.league_service.event.LineupSubmitted;
import it.fantalive.league_service.exception.NotFoundException;
import it.fantalive.league_service.model.FantaTeam;
import it.fantalive.league_service.model.League;
import it.fantalive.league_service.model.Lineup;
import it.fantalive.league_service.outbox.OutboxEvent;
import it.fantalive.league_service.outbox.OutboxRepository;
import it.fantalive.league_service.repository.LineupRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class LineupService {

    private final LeagueService leagueService;
    private final LineupRepository repository;
    private final OutboxRepository outboxRepository;

    public LineupService(LeagueService leagueService, LineupRepository repository,
                         OutboxRepository outboxRepository) {
        this.leagueService = leagueService;
        this.repository = repository;
        this.outboxRepository = outboxRepository;
    }

    /**
     * Salva la formazione e l'evento da pubblicare in UN'UNICA transazione MongoDB.
     * La pubblicazione su Kafka la fa OutboxPublisher, in un secondo momento:
     * questo metodo non dipende più dalla disponibilità di Kafka.
     */
    @Transactional
    public Lineup submitLineup(String leagueId, String teamId, int matchday,
                               List<String> starters, List<String> bench) {
        League league = leagueService.getLeague(leagueId);
        FantaTeam team = league.findTeam(teamId)
                .orElseThrow(() -> new NotFoundException("Squadra non trovata: " + teamId));

        Lineup lineup = Lineup.create(leagueId, team, matchday, starters, bench);
        repository.save(lineup);

        var event = new LineupSubmitted(UUID.randomUUID().toString(), leagueId, teamId,
                team.name(), matchday, lineup.getStarters(), lineup.getSubmittedAt());
        outboxRepository.save(
                OutboxEvent.of(event.eventId(), KafkaTopicConfig.LINEUP_EVENTS, leagueId, event));

        return lineup;
    }

    public Lineup getLineup(String leagueId, String teamId, int matchday) {
        return repository.findById(leagueId + ":" + teamId + ":" + matchday)
                .orElseThrow(() -> new NotFoundException(
                        "Nessuna formazione per la giornata " + matchday));
    }
}
