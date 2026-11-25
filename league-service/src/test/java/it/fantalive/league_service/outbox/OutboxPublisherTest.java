package it.fantalive.league_service.outbox;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    private static final String TOPIC = "lineup-events";

    @Mock
    private OutboxRepository repository;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    /** Crea il publisher passando i mock al costruttore. */
    @InjectMocks
    private OutboxPublisher publisher;

    // --- Helper ---

    private static OutboxEvent event(String id, String key) {
        return OutboxEvent.of(id, TOPIC, key, "payload-" + id);
    }

    /** Come risponde KafkaTemplate quando l'invio riesce. */
    private static CompletableFuture<SendResult<String, Object>> sent() {
        return CompletableFuture.completedFuture(null);
    }

    /** Come risponde KafkaTemplate quando Kafka non è raggiungibile. */
    private static CompletableFuture<SendResult<String, Object>> kafkaDown() {
        return CompletableFuture.failedFuture(new RuntimeException("Kafka non raggiungibile"));
    }

    // --- Test ---

    @Test
    @DisplayName("Pubblica gli eventi in attesa, in ordine, e li segna come pubblicati")
    void publishesPendingEventsInOrder() {
        var first = event("e1", "key-1");
        var second = event("e2", "key-2");
        when(repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()).thenReturn(List.of(first, second));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(sent());

        publisher.publishPending();

        var order = inOrder(kafkaTemplate);
        order.verify(kafkaTemplate).send(TOPIC, "key-1", "payload-e1");
        order.verify(kafkaTemplate).send(TOPIC, "key-2", "payload-e2");

        assertThat(first.getPublishedAt()).isNotNull();
        assertThat(second.getPublishedAt()).isNotNull();
        verify(repository).save(first);
        verify(repository).save(second);
    }

    @Test
    @DisplayName("Se Kafka fallisce, l'evento resta in attesa con tentativo ed errore registrati")
    void failedEventStaysPending() {
        var pending = event("e1", "key-1");
        when(repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()).thenReturn(List.of(pending));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(kafkaDown());

        publisher.publishPending();

        assertThat(pending.getPublishedAt()).isNull();
        assertThat(pending.getAttempts()).isEqualTo(1);
        assertThat(pending.getLastError()).contains("Kafka non raggiungibile");
        verify(repository).save(pending);   // il tentativo fallito viene registrato
    }

    @Test
    @DisplayName("Al giro successivo, con Kafka di nuovo disponibile, l'evento viene pubblicato")
    void failedEventIsPublishedOnNextRun() {
        var pending = event("e1", "key-1");
        when(repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()).thenReturn(List.of(pending));
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(kafkaDown())    // primo giro: Kafka giù
                .thenReturn(sent());        // secondo giro: Kafka tornato

        publisher.publishPending();
        assertThat(pending.getPublishedAt()).isNull();

        publisher.publishPending();
        assertThat(pending.getPublishedAt()).isNotNull();
        assertThat(pending.getAttempts()).isEqualTo(1);
        assertThat(pending.getLastError()).isNull();
    }

    @Test
    @DisplayName("Se un evento fallisce, quelli successivi non lo scavalcano")
    void laterEventsDoNotOvertakeFailedOne() {
        var first = event("e1", "key-1");
        var second = event("e2", "key-2");
        when(repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()).thenReturn(List.of(first, second));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(kafkaDown());

        publisher.publishPending();

        verify(kafkaTemplate, never()).send(eq(TOPIC), eq("key-2"), any());
        assertThat(second.getAttempts()).isZero();
        assertThat(second.getPublishedAt()).isNull();
    }

    @Test
    @DisplayName("Senza eventi in attesa, Kafka non viene chiamato")
    void nothingPendingMeansNoKafkaCalls() {
        when(repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()).thenReturn(List.of());

        publisher.publishPending();

        verifyNoInteractions(kafkaTemplate);
    }
}
