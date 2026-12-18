package org.kidekdev.springaudit.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.kidekdev.springaudit.delivery.AuditBackupService;
import org.kidekdev.springaudit.delivery.AuditRepository;
import org.kidekdev.springaudit.delivery.DatabaseAuditBackupService;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "db", matchIfMissing = true)
@Import(AuditPersistenceConfiguration.class)
class AuditDatabaseBackupConfiguration {
    @Bean
    AuditBackupService databaseAuditBackupService(AuditRepository repository, KafkaAuditPublisher publisher,
                                                  ObjectMapper json, AuditProperties settings) {
        return new DatabaseAuditBackupService(repository, publisher, json, settings.getLease());
    }
}
