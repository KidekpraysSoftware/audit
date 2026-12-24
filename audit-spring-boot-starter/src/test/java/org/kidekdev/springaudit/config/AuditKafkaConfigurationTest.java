package org.kidekdev.springaudit.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.integration.IntegrationAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class AuditKafkaConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AuditAutoConfiguration.class, JacksonAutoConfiguration.class, IntegrationAutoConfiguration.class))
            .withPropertyValues("audit.enabled=true", "audit.reserve-kafka.bootstrap-servers[0]=127.0.0.1:1",
                    "audit.reserve-kafka.template.default-topic=reserve-audit",
                    "audit.backup-kafka.bootstrap-servers[0]=127.0.0.1:1",
                    "audit.backup-kafka.template.default-topic=backup-audit",
                    "audit.backup-kafka.consumer.group-id=audit-test");

    @Test
    void requiresAnExplicitBrokerAddressInsteadOfUsingTheSpringDefault() {
        contextRunner.withPropertyValues("audit.main-kafka.template.default-topic=main-audit").run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasRootCauseMessage("Set bootstrap-servers for audit.main-kafka producer");
        });
    }

    @Test
    void bindsExplicitTopicsAndAllowsProducerSpecificBrokerAddresses() {
        contextRunner.withPropertyValues("audit.main-kafka.producer.properties[bootstrap.servers]=127.0.0.1:1",
                "audit.main-kafka.template.default-topic=main-audit").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean("mainKafkaTemplate", KafkaTemplate.class).getDefaultTopic()).isEqualTo("main-audit");
            assertThat(context.getBean("reserveKafkaTemplate", KafkaTemplate.class).getDefaultTopic()).isEqualTo("reserve-audit");
            assertThat(context.getBean("backupKafkaTemplate", KafkaTemplate.class).getDefaultTopic()).isEqualTo("backup-audit");
            assertThat(context).hasBean("backupKafkaConsumer");
        });
    }
}
