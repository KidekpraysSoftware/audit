package org.kidekdev.springaudit.config;

import org.kidekdev.springaudit.delivery.AuditDelivery;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.kidekdev.springaudit.persistence.AuditEntityMapper;
import org.kidekdev.springaudit.persistence.AuditEntityMapperImpl;
import org.kidekdev.springaudit.persistence.HibernateAuditRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.integration.IntegrationAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;

import javax.sql.DataSource;

@AutoConfiguration(after = {DataSourceAutoConfiguration.class, IntegrationAutoConfiguration.class})
@ConditionalOnProperty(prefix = "audit", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(AuditProperties.class)
public class AuditAutoConfiguration {
    @Bean
    AuditEntityMapper auditEntityMapper() {
        return new AuditEntityMapperImpl();
    }

    @Bean
    HibernateAuditRepository auditRepository(DataSource dataSource, AuditProperties settings, AuditEntityMapper mapper) {
        settings.validate();
        return new HibernateAuditRepository(dataSource, settings, mapper);
    }

    @Bean
    QueueChannel auditIngressChannel(AuditProperties settings) {
        return new QueueChannel(settings.getCapacity());
    }

    @Bean(destroyMethod = "")
    AuditDelivery auditService(AuditProperties settings, HibernateAuditRepository repository,
                               @Qualifier("auditIngressChannel") QueueChannel ingress) {
        return new AuditDelivery(settings, repository, new KafkaAuditPublisher(settings), ingress);
    }

    @Bean
    PollingConsumer auditIngressConsumer(AuditDelivery service) {
        return service.ingressConsumer();
    }
}
