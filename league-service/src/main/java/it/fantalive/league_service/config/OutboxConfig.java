package it.fantalive.league_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling   // attiva i metodi @Scheduled (OutboxPublisher)
public class OutboxConfig {

    /**
     * Spring Boot non crea da solo un transaction manager per MongoDB:
     * senza questo bean, @Transactional non avrebbe effetto sulle operazioni Mongo.
     */
    @Bean
    MongoTransactionManager transactionManager(MongoDatabaseFactory factory) {
        return new MongoTransactionManager(factory);
    }
}
