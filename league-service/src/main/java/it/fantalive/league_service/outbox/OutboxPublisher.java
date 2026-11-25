package it.fantalive.league_service.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Legge gli eventi in attesa nella outbox e li pubblica su Kafka.
 * Se Kafka non risponde, l'evento resta in attesa e si riprova al giro successivo.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OutboxPublisher(OutboxRepository repository, KafkaTemplate<String, Object> kafkaTemplate) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
    }

    // fixedDelay: il giro successivo parte 1 secondo DOPO la fine del precedente (mai sovrapposti)
    @Scheduled(fixedDelayString = "${outbox.publish-interval-ms:1000}")
    public void publishPending() {
        for (OutboxEvent event : repository.findTop100ByPublishedAtIsNullOrderByCreatedAtAsc()) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getKey(), event.getPayload())
                        .get(10, TimeUnit.SECONDS);
                event.markPublished();
                repository.save(event);
                log.info("Evento {} pubblicato su {}", event.getId(), event.getTopic());
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                event.markFailed(e.getMessage());
                repository.save(event);
                log.warn("Pubblicazione dell'evento {} rimandata (tentativo {}): {}",
                        event.getId(), event.getAttempts(), e.getMessage());
                // Ci fermiamo: gli eventi successivi non devono scavalcare quello fallito,
                // altrimenti si perderebbe l'ordine.
                break;
            }
        }
    }
}
