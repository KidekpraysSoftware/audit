package org.kidekdev.springaudit.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class AuditKafkaConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(KafkaConfig.class)
            .withPropertyValues("audit.enabled=true", "audit.reserve-kafka.bootstrap-servers[0]=127.0.0.1:49093",
                    "audit.reserve-kafka.template.default-topic=reserve-audit");

    @Test
    void requiresAnExplicitBrokerAddressInsteadOfUsingTheSpringDefault() {
        contextRunner.withPropertyValues("audit.main-kafka.template.default-topic=main-audit").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasRootCauseMessage("Set bootstrap-servers for audit.main-kafka producer");
        });
    }

    @Test
    void bindsExplicitTopicsAndAllowsProducerSpecificBrokerAddresses() {
        contextRunner.withPropertyValues("audit.main-kafka.producer.properties[bootstrap.servers]=127.0.0.1:39093",
                "audit.main-kafka.template.default-topic=main-audit").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean("mainKafkaTemplate", KafkaTemplate.class).getDefaultTopic()).isEqualTo("main-audit");
            assertThat(context.getBean("reserveKafkaTemplate", KafkaTemplate.class).getDefaultTopic()).isEqualTo("reserve-audit");
            assertThat(context.getBean(AuditProperties.class).getBackupKafka()).isNull();
        });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(AuditProperties.class)
    @Import(AuditKafkaConfiguration.class)
    static class KafkaConfig {
    }
}
