package org.kidekdev.springaudit.demo.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.demo.AuditDemoApplication;
import org.kidekdev.springaudit.demo.dto.CreateConsentEvent;
import org.kidekdev.springaudit.demo.support.DockerAuditLab;
import org.kidekdev.springaudit.kafka.KafkaAuditPublisher;
import org.kidekdev.springaudit.service.AuditService;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.BACKUP;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.MAIN;
import static org.kidekdev.springaudit.demo.support.DockerAuditLab.RESERVE;

class AuditFailoverIT {
    private static final UUID CONSENT_ID = UUID.randomUUID();

    @Test
    void deliversAuditJsonToMainThenReserveWithoutUsingBackupKafka() throws Exception {
        String topic = DockerAuditLab.topic();
        DockerAuditLab.createBackupTopic(topic);
        try (var app = new SpringApplicationBuilder(AuditDemoApplication.class).web(WebApplicationType.NONE).run(
                     "--spring.jackson.serialization.write-dates-as-timestamps=true",
                     "--audit.main-kafka.bootstrap-servers=" + MAIN,
                     "--audit.reserve-kafka.bootstrap-servers=" + RESERVE,
                     "--audit.backup-kafka.bootstrap-servers=" + BACKUP,
                     "--audit.main-kafka.template.default-topic=" + topic,
                     "--audit.reserve-kafka.template.default-topic=" + topic,
                     "--audit.backup-kafka.template.default-topic=" + topic,
                     "--audit.backup-kafka.consumer.group-id=" + topic,
                     "--audit.main-kafka.producer.compression-type=gzip",
                     "--audit.main-kafka.producer.properties[max.block.ms]=700",
                     "--audit.reserve-kafka.producer.properties[max.block.ms]=900",
                     "--audit.main-kafka.producer.properties[delivery.timeout.ms]=2000",
                     "--audit.reserve-kafka.producer.properties[delivery.timeout.ms]=3000")) {
            var mainTemplate = app.getBean("mainKafkaTemplate", KafkaTemplate.class);
            var reserveTemplate = app.getBean("reserveKafkaTemplate", KafkaTemplate.class);
            var mainBreaker = app.getBean("mainCircuitBreaker", CircuitBreaker.class);
            var reserveBreaker = app.getBean("reserveCircuitBreaker", CircuitBreaker.class);
            var mainExecutor = app.getBean("mainKafkaExecutor", ExecutorService.class);
            var reserveExecutor = app.getBean("reserveKafkaExecutor", ExecutorService.class);
            var slots = List.of(app.getBean("mainLiveSlots", Semaphore.class),
                    app.getBean("mainRecoverySlots", Semaphore.class),
                    app.getBean("reserveLiveSlots", Semaphore.class),
                    app.getBean("reserveRecoverySlots", Semaphore.class));
            assertEquals(4, Set.copyOf(slots).size());
            assertEquals(List.of(32, 16, 32, 16), slots.stream().map(Semaphore::availablePermits).toList());
            assertNotSame(mainExecutor, reserveExecutor);
            for (var executor : List.of(mainExecutor, reserveExecutor)) {
                assertTrue(executor.submit(() -> Thread.currentThread().isVirtual()).get(5, TimeUnit.SECONDS));
            }
            assertNotSame(mainTemplate.getProducerFactory(), reserveTemplate.getProducerFactory());
            assertNotSame(mainBreaker, reserveBreaker);
            assertSame(app.getBean("kafkaTemplate"), app.getBean(KafkaTemplate.class));
            for (var template : List.of(mainTemplate, reserveTemplate)) {
                assertEquals(topic, template.getDefaultTopic());
            }
            var recoveryTimeout = app.getBean("kafkaRecoveryTimeout", Duration.class);
            assertEquals(Duration.ofMillis(7_600), recoveryTimeout);
            assertSame(recoveryTimeout, app.getBean(KafkaAuditPublisher.class).recoveryTimeout());
            assertEquals("gzip", mainTemplate.getProducerFactory().getConfigurationProperties()
                    .get(ProducerConfig.COMPRESSION_TYPE_CONFIG));
            AuditService audit = app.getBean(AuditService.class);
            ObjectMapper objectMapper = app.getBean(ObjectMapper.class);
            var main = submit(audit);
            var direct = DockerAuditLab.scan(MAIN, topic);
            assertEquals(1, direct.size());
            assertBody(objectMapper, main, direct.get(main.id()));

            try {
                DockerAuditLab.stop("kafka-main");
                var reserve = submit(audit);
                var fallback = DockerAuditLab.scan(RESERVE, topic);
                assertEquals(1, fallback.size());
                assertBody(objectMapper, reserve, fallback.get(reserve.id()));
                assertEquals(1, mainBreaker.getMetrics().getNumberOfFailedCalls());
                assertEquals(1, reserveBreaker.getMetrics().getNumberOfSuccessfulCalls());
                assertEquals(2, audit.stats().kafkaAcknowledged());
                assertEquals(0, audit.stats().backupKafkaAccepted());
                assertTrue(DockerAuditLab.scan(BACKUP, topic).isEmpty());
            } finally {
                DockerAuditLab.start("kafka-main");
            }
        }
    }

    private static CreateConsentEvent submit(AuditService audit) throws Exception {
        var event = event();
        audit.audit(event).toCompletableFuture().get(20, TimeUnit.SECONDS);
        return event;
    }

    private static void assertBody(ObjectMapper objectMapper, CreateConsentEvent event, String body) throws Exception {
        assertNotNull(body);
        var message = objectMapper.readTree(body);
        assertEquals(4, message.size());
        assertEquals(event.id().toString(), message.path("id").asText());
        assertFalse(message.has("serviceName"));
        assertEquals(event.getOccurredAt().toString(), message.path("occurredAt").asText());
        assertEquals(event.getType(), message.path("type").asText());
        var params = message.path("params");
        assertEquals(1, params.size());
        assertEquals(CONSENT_ID.toString(), params.path("consentId").asText());
    }

    private static CreateConsentEvent event() {
        return new CreateConsentEvent(UUID.randomUUID(), Instant.now(), CONSENT_ID);
    }
}
