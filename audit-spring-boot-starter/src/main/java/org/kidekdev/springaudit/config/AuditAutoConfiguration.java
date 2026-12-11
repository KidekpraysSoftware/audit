package org.kidekdev.springaudit.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.kidekdev.springaudit.delivery.AuditDelivery;
import org.kidekdev.springaudit.delivery.AuditRepository;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.integration.IntegrationAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;

@AutoConfiguration(after = {DataSourceAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class,
        IntegrationAutoConfiguration.class})
@ConditionalOnProperty(prefix = "audit", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(AuditProperties.class)
@Import(AuditPersistenceConfiguration.class)
public class AuditAutoConfiguration {
    @Bean
    QueueChannel auditIngressChannel(AuditProperties settings) {
        return new QueueChannel(settings.getCapacity());
    }

    @Bean(destroyMethod = "")
    AuditDelivery auditService(AuditProperties settings, AuditRepository repository,
                               @Qualifier("auditIngressChannel") QueueChannel ingress, ObjectMapper json,
                               ObjectProvider<SslBundles> sslBundles,
                               @Value("${spring.application.name:application}") String serviceName) {
        var auditJson = json.copy().disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        var publisher = new KafkaAuditPublisher(settings, sslBundles.getIfAvailable());
        return new AuditDelivery(settings, repository, publisher, ingress, auditJson, serviceName);
    }

    @Bean
    PollingConsumer auditIngressConsumer(AuditDelivery service) {
        return service.ingressConsumer();
    }
}
