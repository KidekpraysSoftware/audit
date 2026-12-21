package org.kidekdev.springaudit.demo.delivery;

import jakarta.persistence.EntityManagerFactory;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.demo.AuditDemoApplication;
import org.kidekdev.springaudit.demo.dto.CreateConsentEvent;
import org.kidekdev.springaudit.demo.support.DockerAuditLab;
import org.kidekdev.springaudit.demo.support.TestSchema;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.kidekdev.springaudit.service.AuditBackupService;
import org.kidekdev.springaudit.service.AuditService;
import org.kidekdev.springaudit.service.KafkaAuditBackupServiceImpl;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.BACKUP;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.MAIN;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.RESERVE;

class AuditKafkaBackupIT {
    @Test
    void pausesWithoutCommittingAndReplaysThroughReserveAfterRestart() throws Exception {
        String topic = DockerAuditLab.topic();
        String group = "replay-" + UUID.randomUUID();
        DockerAuditLab.createBackupTopic(topic);

        try {
            DockerAuditLab.stop("postgres", "kafka-main", "kafka-reserve");
            var first = event();
            var second = event();
            try (var app = kafkaApp(topic, group)) {
                assertInstanceOf(KafkaAuditBackupServiceImpl.class, app.getBean(AuditBackupService.class));
                assertTrue(app.getBeansOfType(EntityManagerFactory.class).isEmpty());
                assertTrue(app.getBeansOfType(AuditRepository.class).isEmpty());

                var audit = app.getBean(AuditService.class);
                var firstReceipt = audit.audit(first).toCompletableFuture();
                var secondReceipt = audit.audit(second).toCompletableFuture();
                firstReceipt.get(12, TimeUnit.SECONDS);
                secondReceipt.get(12, TimeUnit.SECONDS);
                assertEquals(2, audit.stats().backupKafkaAccepted());
                assertEquals(0, audit.stats().databaseAccepted());
                awaitPaused(app);
                assertEquals(0, DockerAuditLab.committedBackupOffsets(group));
            }

            var stored = DockerAuditLab.scan(BACKUP, topic);
            assertEquals(2, stored.size());
            assertTrue(stored.containsKey(first.id()));
            assertTrue(stored.containsKey(second.id()));
            try (var app = kafkaApp(topic, group)) {
                awaitPaused(app);
                assertEquals(0, DockerAuditLab.committedBackupOffsets(group));
                DockerAuditLab.start("kafka-reserve");
                var audit = app.getBean(AuditService.class);
                DockerAuditLab.eventually(() -> audit.stats().recovered() == 2, Duration.ofSeconds(25));
                assertEquals(2, DockerAuditLab.committedBackupOffsets(group));
                assertEquals(stored, DockerAuditLab.scan(RESERVE, topic));

                DockerAuditLab.stop("kafka-reserve", "kafka-backup");
                var failed = audit.audit(event()).toCompletableFuture();
                var error = assertThrows(ExecutionException.class, () -> failed.get(12, TimeUnit.SECONDS));
                assertTrue(error.getCause().getMessage().contains("could not be saved to backup Kafka"));
                assertEquals(1, audit.stats().backupKafkaFailures());
                assertEquals(0, audit.stats().pending());
            }
        } finally {
            DockerAuditLab.start("postgres", "kafka-main", "kafka-reserve", "kafka-backup");
        }
    }

    private static void awaitPaused(ConfigurableApplicationContext app) throws InterruptedException {
        var consumer = app.getBean("backupKafkaConsumer", KafkaMessageListenerContainer.class);
        DockerAuditLab.eventually(consumer::isContainerPaused, Duration.ofSeconds(20));
    }

    private static ConfigurableApplicationContext kafkaApp(String topic, String group) {
        return new SpringApplicationBuilder(AuditDemoApplication.class).web(WebApplicationType.NONE).run(
                "--spring.datasource.url=" + TestSchema.JDBC,
                "--audit.backup-mode=kafka", "--audit.backup-kafka-pause=2s", "--audit.ingress-flush-threshold=0",
                "--audit.main-kafka.bootstrap-servers=" + MAIN,
                "--audit.reserve-kafka.bootstrap-servers=" + RESERVE,
                "--audit.backup-kafka.bootstrap-servers=" + BACKUP,
                "--audit.main-kafka.template.default-topic=" + topic,
                "--audit.reserve-kafka.template.default-topic=" + topic,
                "--audit.backup-kafka.template.default-topic=" + topic,
                "--audit.backup-kafka.consumer.group-id=" + group,
                "--audit.main-kafka.producer.properties[max.block.ms]=500",
                "--audit.reserve-kafka.producer.properties[max.block.ms]=500",
                "--audit.backup-kafka.producer.properties[max.block.ms]=500",
                "--audit.main-kafka.producer.properties[delivery.timeout.ms]=2000",
                "--audit.reserve-kafka.producer.properties[delivery.timeout.ms]=2000",
                "--audit.backup-kafka.producer.properties[delivery.timeout.ms]=2000");
    }

    private static CreateConsentEvent event() {
        return new CreateConsentEvent(UUID.randomUUID(), Instant.now(), UUID.randomUUID());
    }
}
