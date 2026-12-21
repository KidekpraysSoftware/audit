package org.kidekdev.springaudit.demo;

import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.persistence.AuditEventEntity;
import org.kidekdev.springaudit.persistence.AuditEventJpaRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@Configuration(proxyBeanMethods = false)
@ConditionOnAuditEnabled
@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "db", matchIfMissing = true)
@Import({DataSourceAutoConfiguration.class, HibernateJpaAutoConfiguration.class})
@EntityScan(basePackageClasses = {AuditDemoApplication.class, AuditEventEntity.class})
@EnableJpaRepositories(basePackageClasses = {AuditDemoApplication.class, AuditEventJpaRepository.class})
public class AuditDatabaseConfiguration {
}
