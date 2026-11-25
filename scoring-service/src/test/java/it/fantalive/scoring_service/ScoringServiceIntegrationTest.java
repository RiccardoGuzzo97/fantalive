package it.fantalive.scoring_service;

import it.fantalive.scoring_service.event.*;
import it.fantalive.scoring_service.model.PlayerMatchScore;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
import org.springframework.kafka.support.KafkaHeaders;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;

import java.nio.charset.StandardCharsets;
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
    private static final String DLT = "match-events.DLT";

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

    /** Invia una stringa grezza, senza passare dal serializzatore JSON: serve per la poison pill. */
    private void sendRaw(String key, String value) throws Exception {
        var props = Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>("match-events", key, value)).get(10, TimeUnit.SECONDS);
        }
    }

    private PlayerMatchScore score() {
        return mongoTemplate.findById("1:" + matchId + ":" + playerId, PlayerMatchScore.class);
    }

    /** Legge da un topic i messaggi con la chiave indicata, finché ne trova almeno expectedAtLeast. */
    private List<ConsumerRecord<String, String>> readRecords(String topic, String key, int expectedAtLeast) {
        var found = new ArrayList<ConsumerRecord<String, String>>();
        var props = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(topic));
            await().atMost(TIMEOUT).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (key.equals(r.key())) found.add(r);
                });
                return found.size() >= expectedAtLeast;
            });
        }
        return found;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        var h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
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
        assertThat(readRecords("player-scores", playerId, 3)).hasSizeGreaterThanOrEqualTo(3);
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

        var snapshots = readRecords("player-scores", playerId, 3);
        var last = snapshots.getLast().value();
        assertThat(last).contains("\"fantavoto\":9.5");
        assertThat(last).contains("\"version\":3");
    }

    @Test
    @DisplayName("Un evento non valido finisce nel DLT, senza bloccare gli eventi successivi")
    void invalidEventGoesToDeadLetterTopic() throws Exception {
        send(rating("bad-rating", 15.0));   // voto fuori intervallo: InvalidEventException
        send(goal("goal-1"));                // evento valido subito dopo

        // Il consumer non si blocca: il gol successivo viene elaborato
        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getGoals()).isEqualTo(1);
        });

        var s = score();
        assertThat(s.getRating()).isNull();                       // il voto non valido non è stato applicato
        assertThat(s.getProcessedEventIds()).containsExactly("goal-1");

        // L'evento non valido è conservato nel DLT, con il motivo del fallimento
        var dead = readRecords(DLT, matchId, 1).getFirst();
        assertThat(dead.value()).contains("\"eventId\":\"bad-rating\"");
        assertThat(header(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo("match-events");
        assertThat(header(dead, KafkaHeaders.DLT_EXCEPTION_STACKTRACE)).contains("Voto non valido");
    }

    @Test
    @DisplayName("Un messaggio illeggibile (poison pill) finisce nel DLT con i byte originali")
    void poisonPillGoesToDeadLetterTopic() throws Exception {
        String garbage = "{ questo non è JSON valido";
        sendRaw(matchId, garbage);
        send(goal("goal-1"));                // evento valido subito dopo

        // Il consumer non si blocca sulla poison pill
        await().atMost(TIMEOUT).untilAsserted(() -> {
            var s = score();
            assertThat(s).isNotNull();
            assertThat(s.getGoals()).isEqualTo(1);
        });

        // Nel DLT c'è il messaggio originale, identico byte per byte
        var dead = readRecords(DLT, matchId, 1).getFirst();
        assertThat(dead.value()).isEqualTo(garbage);
        assertThat(header(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo("match-events");
    }
}
