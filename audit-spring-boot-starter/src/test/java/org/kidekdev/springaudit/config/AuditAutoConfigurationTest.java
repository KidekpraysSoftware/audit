package org.kidekdev.springaudit.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.kidekdev.springaudit.mapper.AuditMessageMapper;
import org.kidekdev.springaudit.mapper.AuditMessageMapperImpl;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.kidekdev.springaudit.service.AuditBackupService;
import org.kidekdev.springaudit.service.AuditBackupServiceImpl;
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
                    AuditPersistenceConfiguration.class, AuditProperties.class, AuditMessageMapperImpl.class,
                    KafkaAuditPublisher.class, AuditServiceImpl.class, AuditBackupServiceImpl.class,
                    KafkaAuditBackupServiceImpl.class);

    @Test
    void skipsAuditBeansByDefault() {
        contextRunner.run(AuditAutoConfigurationTest::assertAuditBeansAbsent);
    }

    @ParameterizedTest
    @ValueSource(strings = {"db", "kafka"})
    void skipsAuditBeansWhenDisabled(String backupMode) {
        contextRunner.withPropertyValues("audit.enabled=false", "audit.backup-mode=" + backupMode)
                .run(AuditAutoConfigurationTest::assertAuditBeansAbsent);
    }

    private static void assertAuditBeansAbsent(AssertableApplicationContext context) {
        assertThat(context).hasNotFailed()
                .doesNotHaveBean(AuditAutoConfiguration.class)
                .doesNotHaveBean(AuditKafkaConfiguration.class)
                .doesNotHaveBean(AuditKafkaConfiguration.KafkaBackupConfiguration.class)
                .doesNotHaveBean(AuditPersistenceConfiguration.class)
                .doesNotHaveBean(AuditProperties.class)
                .doesNotHaveBean(AuditMessageMapper.class)
                .doesNotHaveBean(KafkaAuditPublisher.class)
                .doesNotHaveBean(AuditService.class)
                .doesNotHaveBean(AuditBackupService.class)
                .doesNotHaveBean(AuditRepository.class)
                .doesNotHaveBean("auditIngressConsumer");
    }
}
