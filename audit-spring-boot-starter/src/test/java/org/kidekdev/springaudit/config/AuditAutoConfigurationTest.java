package org.kidekdev.springaudit.config;

import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.kidekdev.springaudit.mapper.AuditMessageMapper;
import org.kidekdev.springaudit.mapper.AuditMessageMapperImpl;
import org.kidekdev.springaudit.service.AuditBackupService;
import org.kidekdev.springaudit.service.AuditService;
import org.kidekdev.springaudit.service.AuditServiceImpl;
import org.kidekdev.springaudit.service.KafkaAuditBackupServiceImpl;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class AuditAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AuditAutoConfiguration.class))
            .withUserConfiguration(AuditKafkaConfiguration.class, AuditKafkaConfiguration.KafkaBackupConfiguration.class,
                    AuditProperties.class, AuditMessageMapperImpl.class, KafkaAuditPublisher.class,
                    AuditServiceImpl.class, KafkaAuditBackupServiceImpl.class);

    @Test
    void skipsAuditBeansByDefault() {
        contextRunner.run(AuditAutoConfigurationTest::assertAuditBeansAbsent);
    }

    @Test
    void skipsAuditBeansWhenDisabled() {
        contextRunner.withPropertyValues("audit.enabled=false")
                .run(AuditAutoConfigurationTest::assertAuditBeansAbsent);
    }

    private static void assertAuditBeansAbsent(AssertableApplicationContext context) {
        assertThat(context).hasNotFailed()
                .doesNotHaveBean(AuditAutoConfiguration.class)
                .doesNotHaveBean(AuditKafkaConfiguration.class)
                .doesNotHaveBean(AuditKafkaConfiguration.KafkaBackupConfiguration.class)
                .doesNotHaveBean(AuditProperties.class)
                .doesNotHaveBean(AuditMessageMapper.class)
                .doesNotHaveBean(KafkaAuditPublisher.class)
                .doesNotHaveBean(AuditService.class)
                .doesNotHaveBean(AuditBackupService.class)
                .doesNotHaveBean("backupKafkaConsumer")
                .doesNotHaveBean("auditIngressConsumer");
    }
}
