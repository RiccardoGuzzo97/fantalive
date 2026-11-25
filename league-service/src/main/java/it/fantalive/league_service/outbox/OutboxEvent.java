package it.fantalive.league_service.outbox;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

/**
 * Evento in attesa di essere pubblicato su Kafka.
 * Viene salvato nella STESSA transazione del dato a cui si riferisce:
 * o esistono entrambi, o nessuno dei due.
 */
@Document("outbox")
public class OutboxEvent {

    @Id
    private String id;              // = eventId dell'evento
    private String topic;
    private String key;
    private Object payload;         // l'evento vero e proprio (es. LineupSubmitted)
    private Instant createdAt;
    private Instant publishedAt;    // null finché non è stato pubblicato
    private int attempts;
    private String lastError;

    protected OutboxEvent() {}

    public static OutboxEvent of(String eventId, String topic, String key, Object payload) {
        var e = new OutboxEvent();
        e.id = eventId;
        e.topic = topic;
        e.key = key;
        e.payload = payload;
        e.createdAt = Instant.now();
        return e;
    }

    public void markPublished() {
        this.publishedAt = Instant.now();
        this.lastError = null;
    }

    public void markFailed(String error) {
        this.attempts++;
        this.lastError = error;
    }

    public String getId() { return id; }
    public String getTopic() { return topic; }
    public String getKey() { return key; }
    public Object getPayload() { return payload; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getPublishedAt() { return publishedAt; }
    public int getAttempts() { return attempts; }
    public String getLastError() { return lastError; }
}
