package org.kidekdev.springaudit.config;

import org.kidekdev.springaudit.persistence.AuditEntityMapperImpl;
import org.kidekdev.springaudit.persistence.AuditEventJpaRepository;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.kidekdev.springaudit.persistence.AuditRepositoryImpl;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration(proxyBeanMethods = false)
@ConditionOnAuditEnabled
@ConditionalOnClass(JpaRepository.class)
@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "db", matchIfMissing = true)
public class AuditPersistenceConfiguration {
    @Bean
    AuditRepository auditRepository(AuditEventJpaRepository events, PlatformTransactionManager transactions) {
        return new AuditRepositoryImpl(events, transactions, new AuditEntityMapperImpl());
    }
}
