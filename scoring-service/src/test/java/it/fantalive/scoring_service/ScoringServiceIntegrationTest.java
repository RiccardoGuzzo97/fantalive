package it.fantalive.scoring_service;

import it.fantalive.scoring_service.event.*;
import it.fantalive.scoring_service.model.PlayerMatchScore;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Test di integrazione dello scoring-service con Kafka e MongoDB veri,
 * avviati in container usa e getta da Testcontainers.
 */
@SpringBootTest
@Testcontainers
class ScoringServiceIntegrationTest {

    // --- Infrastruttura: container condivisi da tutti i test della classe ---

    @Container
    @ServiceConnection   // Spring Boot configura da solo bootstrap-servers verso questo container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    @Container
    @ServiceConnection   // ...e la connection string di Mongo verso questo
    static MongoDBContainer mongo = new MongoDBContainer("mongo:8.0");

    /** Nel sistema vero il topic lo crea il producer: nel test lo creiamo noi. */
    @TestConfiguration
    static class TestTopics {
        @Bean
        NewTopic matchEventsTopic() {
            return TopicBuilder.name("match-events").partitions(3).replicas(1).build();
        }
    }

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private MongoTemplate mongoTemplate;

    // Ogni test usa partita e giocatore diversi: i test non si influenzano a vicenda
    private String matchId;
    private String playerId;

    @BeforeEach
    void setUp() {
        matchId = "M-" + UUID.randomUUID();
        playerId = "P-" + UUID.randomUUID();
    }

    // --- Helper ---

    private GoalScored goal(String eventId) {
        return new GoalScored(eventId, matchId, 1, playerId, "Tester", 10, Instant.now());
    }

    private AssistMade assist(String eventId) {
        return new AssistMade(eventId, matchId, 1, playerId, "Tester", 20, Instant.now());
    }

    private CardGiven yellowCard(String eventId) {
        return new CardGiven(eventId, matchId, 1, playerId, "Tester", CardGiven.Card.YELLOW, 30, Instant.now());
    }

    private PlayerRated rating(String eventId, double value) {
        return new PlayerRated(eventId, matchId, 1, playerId, "Tester", value, Instant.now());
    }

    /** Invia l'evento con chiave matchId, come fa il producer, e attende la conferma. */
    private void send(MatchEvent event) throws Exception {
        kafkaTemplate.send("match-events", event.matchId(), event).get(10, TimeUnit.SECONDS);
    }

    private PlayerMatchScore score() {
        return mongoTemplate.findById("1:" + matchId + ":" + playerId, PlayerMatchScore.class);
    }

    /** Legge dal topic player-scores gli snapshot di questo giocatore (chiave = playerId). */
    private List<String> playerScoreSnapshots(int expectedAtLeast) {
        var snapshots = new ArrayList<String>();
        var props = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("player-scores"));
            await().atMost(TIMEOUT).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (playerId.equals(r.key())) snapshots.add(r.value());
                });
                return snapshots.size() >= expectedAtLeast;
            });
        }
        return snapshots;
    }

    // --- Test ---

    @Test
    @DisplayName("Un gol inviato su Kafka viene applicato e salvato su MongoDB")
    void goalIsAppliedAndSaved() throws Exception {
        send(goal("goal-1"));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getGoals()).isEqualTo(1);
            assertThat(s.getBonus()).isEqualTo(3.0);
            assertThat(s.getProcessedEventIds()).containsExactly("goal-1");
        });
    }

    @Test
    @DisplayName("Un evento duplicato viene ignorato, ma lo snapshot viene ripubblicato")
    void duplicateEventIsIgnored() throws Exception {
        send(goal("goal-1"));
        send(goal("goal-1"));        // stesso eventId: duplicato
        send(assist("assist-1"));    // evento "sentinella"

        // Stessa chiave (matchId) = stessa partizione = elaborazione in ordine.
        // Quando vediamo l'assist, il duplicato è sicuramente già stato elaborato.
        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getAssists()).isEqualTo(1);
        });

        var s = score();
        assertThat(s.getGoals()).isEqualTo(1);           // il gol è contato UNA volta
        assertThat(s.getBonus()).isEqualTo(4.0);         // +3 gol, +1 assist
        assertThat(s.getProcessedEventIds()).containsExactlyInAnyOrder("goal-1", "assist-1");

        // Tre eventi in ingresso = tre snapshot in uscita, compreso quello del duplicato
        assertThat(playerScoreSnapshots(3)).hasSizeGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("Gol, giallo e voto 7 producono fantavoto 9.5, salvato e pubblicato")
    void fullMatchProducesFantavoto() throws Exception {
        send(goal("goal-1"));
        send(yellowCard("yellow-1"));
        send(rating("rating-1", 7.0));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getRating()).isEqualTo(7.0);
            assertThat(s.getFantavoto()).isEqualTo(9.5);    // 7 + 3 - 0.5
        });

        var snapshots = playerScoreSnapshots(3);
        var last = snapshots.getLast();
        assertThat(last).contains("\"fantavoto\":9.5");
        assertThat(last).contains("\"version\":3");
    }

    @Test
    @DisplayName("Un evento non valido non blocca il consumer: gli eventi successivi vengono elaborati")
    void invalidEventDoesNotBlockConsumer() throws Exception {
        send(rating("bad-rating", 15.0));   // voto fuori intervallo: ScoringRules lancia eccezione
        send(goal("goal-1"));                // evento valido subito dopo

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getGoals()).isEqualTo(1);
        });

        var s = score();
        assertThat(s.getRating()).isNull();                       // il voto non valido non è stato applicato
        assertThat(s.getProcessedEventIds()).containsExactly("goal-1");
    }
}
