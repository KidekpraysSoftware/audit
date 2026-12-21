package org.kidekdev.springaudit.config;

import org.kidekdev.springaudit.mapper.AuditMessageMapperImpl;
import org.kidekdev.springaudit.service.AuditBackupServiceImpl;
import org.kidekdev.springaudit.service.AuditServiceImpl;
import org.kidekdev.springaudit.service.KafkaAuditBackupServiceImpl;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.integration.IntegrationAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;

@AutoConfiguration(after = {DataSourceAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class,
        IntegrationAutoConfiguration.class, KafkaAutoConfiguration.class})
@ConditionalOnProperty(prefix = "audit", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(AuditProperties.class)
@Import({AuditKafkaConfiguration.class, AuditPersistenceConfiguration.class, AuditMessageMapperImpl.class,
        AuditServiceImpl.class, AuditBackupServiceImpl.class, KafkaAuditBackupServiceImpl.class})
public class AuditAutoConfiguration {
    @Bean
    QueueChannel auditIngressChannel(AuditProperties settings) {
        settings.validate();
        return new QueueChannel(settings.getCapacity());
    }

    @Bean
    PollingConsumer auditIngressConsumer(AuditServiceImpl service) {
        return service.ingressConsumer();
    }
}
