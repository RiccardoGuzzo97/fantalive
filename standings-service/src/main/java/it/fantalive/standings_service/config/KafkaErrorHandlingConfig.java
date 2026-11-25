package it.fantalive.standings_service.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Gestione degli errori dei consumer dello standings-service:
 * retry con backoff esponenziale per gli errori passeggeri,
 * Dead Letter Topic per i messaggi che falliscono comunque.
 * I messaggi illeggibili (poison pill) vanno nel DLT senza retry:
 * Spring Kafka tratta DeserializationException come non ritentabile di default.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    @Bean
    NewTopic lineupEventsDlt() {
        return TopicBuilder.name("lineup-events.DLT").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic playerScoresDlt() {
        return TopicBuilder.name("player-scores.DLT").partitions(3).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> kafkaTemplate,
                                          ProducerFactory<?, ?> producerFactory) {

        // I messaggi illeggibili non hanno un oggetto Java: si pubblicano i byte originali
        var bytesFactory = new DefaultKafkaProducerFactory<String, byte[]>(
                new HashMap<>(producerFactory.getConfigurationProperties()),
                new StringSerializer(), new ByteArraySerializer());
        var bytesTemplate = new KafkaTemplate<>(bytesFactory);

        // L'ordine conta: prima il tipo più specifico, poi Object come caso generale
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, kafkaTemplate);

        // Destinazione: <topic>.DLT; partizione -1 = la sceglie Kafka in base alla chiave
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", -1));

        // 3 nuovi tentativi, dopo 1, 2 e 4 secondi
        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000);
        backOff.setMultiplier(2.0);

        var handler = new DefaultErrorHandler(recoverer, backOff);

        handler.setRetryListeners((record, ex, attempt) ->
                log.warn("Tentativo {} fallito (topic {}, offset {}): {}",
                        attempt, record.topic(), record.offset(), ex.getMessage()));

        return handler;
    }
}
