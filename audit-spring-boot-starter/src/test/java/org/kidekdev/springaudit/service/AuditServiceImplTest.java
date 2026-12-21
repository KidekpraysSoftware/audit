package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.enums.BackupMode;
import org.kidekdev.springaudit.kafka.AuditPublisher;
import org.kidekdev.springaudit.mapper.AuditMessageMapperImpl;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AuditServiceImplTest {
    @Test
    void flushesTheWholeIngressSnapshotAt300WithoutWaitingOnCallingThread() throws Exception {
        var dispatchEntered = new CountDownLatch(1);
        var releaseDispatch = new CountDownLatch(1);
        var dbEntered = new CountDownLatch(1);
        var releaseDb = new CountDownLatch(1);
        var db = new MemoryRepository(() -> {
            dbEntered.countDown();
            await(releaseDb);
        });
        var publisher = new ControlledPublisher(() -> {
            dispatchEntered.countDown();
            await(releaseDispatch);
        });
        try (var context = context(db, publisher)) {
            var audit = context.getBean(AuditService.class);
            try {
                var inFlight = audit.audit(new TestAuditEvent());
                await(dispatchEntered);
                var events = IntStream.range(0, 300).mapToObj(index -> new TestAuditEvent()).toList();
                var receipts = assertTimeoutPreemptively(Duration.ofSeconds(2),
                        () -> events.stream().map(audit::audit).map(CompletionStage::toCompletableFuture).toList());
                releaseDispatch.countDown();
                await(dbEntered);
                assertTrue(receipts.stream().noneMatch(CompletableFuture::isDone));
                releaseDb.countDown();
                CompletableFuture.allOf(receipts.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
                assertEquals(events.stream().map(AuditEvent::id).collect(Collectors.toSet()), db.ids);
                assertEquals(1, publisher.sends.get(), "Pressure flush should route the queued events to PostgreSQL");
                publisher.result.complete(null);
                inFlight.toCompletableFuture().get(5, TimeUnit.SECONDS);
                var stats = audit.stats();
                assertEquals(1, stats.kafkaAcknowledged());
                assertEquals(events.size(), stats.databaseAccepted());
            } finally {
                releaseDispatch.countDown();
                releaseDb.countDown();
            }
        }
    }

    @Test
    void springDestroysTheAuditBeanAndFlushesAnUnconfirmedKafkaSend() throws Exception {
        var publisher = new ControlledPublisher();
        var db = new MemoryRepository();
        var event = new TestAuditEvent();
        CompletionStage<Void> receipt;
        try (var context = context(db, publisher)) {
            receipt = context.getBean(AuditService.class).audit(event);
            await(publisher.sent);
            assertFalse(receipt.toCompletableFuture().isDone());
        }
        receipt.toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Set.of(event.id()), db.ids);
    }

    @Test
    @SuppressWarnings("unchecked")
    void kafkaBackupPersistsPressureFlushAndUnconfirmedShutdownMessage() throws Exception {
        var config = new AuditProperties();
        config.setBackupMode(BackupMode.KAFKA);
        config.setIngressFlushThreshold(2);
        config.setShutdownTimeout(Duration.ofSeconds(2));
        var objectMapper = JsonMapper.builder().addModule(new JavaTimeModule()).build();
        var releaseDispatch = new CountDownLatch(1);
        var enteredDispatch = new CountDownLatch(1);
        var publisher = new ControlledPublisher(() -> {
            enteredDispatch.countDown();
            await(releaseDispatch);
        });
        var template = (KafkaTemplate<String, JsonNode>) mock(KafkaTemplate.class);
        var consumer = (KafkaMessageListenerContainer<String, String>) mock(KafkaMessageListenerContainer.class);
        doAnswer(call -> {
            call.<Runnable>getArgument(0).run();
            return null;
        }).when(consumer).stop(any(Runnable.class));
        var backupAck = new CompletableFuture<SendResult<String, JsonNode>>();
        when(template.sendDefault(anyString(), any(JsonNode.class))).thenReturn(backupAck);
        var backup = new KafkaAuditBackupServiceImpl(template, consumer, publisher, objectMapper, Runnable::run);

        var inFlight = new TestAuditEvent();
        var first = new TestAuditEvent();
        var second = new TestAuditEvent();
        CompletionStage<Void> shutdownReceipt;
        try (var context = context(() -> new AuditServiceImpl(config, backup, publisher, new AuditMessageMapperImpl(),
                new QueueChannel(config.getCapacity()), objectMapper))) {
            var audit = context.getBean(AuditService.class);
            shutdownReceipt = audit.audit(inFlight);
            try {
                await(enteredDispatch);
                var firstReceipt = audit.audit(first).toCompletableFuture();
                var secondReceipt = audit.audit(second).toCompletableFuture();
                releaseDispatch.countDown();
                verify(template, timeout(5_000)).sendDefault(eq(first.id().toString()), any(JsonNode.class));
                verify(template, timeout(5_000)).sendDefault(eq(second.id().toString()), any(JsonNode.class));
                assertFalse(firstReceipt.isDone());
                assertFalse(secondReceipt.isDone());
                backupAck.complete(null);
                CompletableFuture.allOf(firstReceipt, secondReceipt).get(5, TimeUnit.SECONDS);
                assertEquals(2, audit.stats().backupKafkaAccepted());
                assertEquals(0, audit.stats().databaseAccepted());
            } finally {
                releaseDispatch.countDown();
            }
        }
        shutdownReceipt.toCompletableFuture().get(5, TimeUnit.SECONDS);
        verify(template).sendDefault(eq(inFlight.id().toString()), any(JsonNode.class));
        assertEquals(1, publisher.sends.get());
    }

    private static AnnotationConfigApplicationContext context(AuditRepository db, AuditPublisher publisher) {
        var config = new AuditProperties();
        config.setShutdownTimeout(Duration.ofSeconds(2));
        var objectMapper = JsonMapper.builder().addModule(new JavaTimeModule()).build();
        var backup = new AuditBackupServiceImpl(db, publisher, objectMapper, config);
        return context(() -> new AuditServiceImpl(config, backup, publisher, new AuditMessageMapperImpl(),
                new QueueChannel(config.getCapacity()), objectMapper));
    }

    private static AnnotationConfigApplicationContext context(Supplier<AuditServiceImpl> service) {
        var context = new AnnotationConfigApplicationContext();
        TestPropertyValues.of("audit.enabled=true").applyTo(context);
        context.register(IntegrationSupport.class);
        context.registerBean("auditService", AuditServiceImpl.class, service,
                definition -> ((org.springframework.beans.factory.support.AbstractBeanDefinition) definition).setDestroyMethodName(""));
        context.registerBean("auditIngressConsumer", PollingConsumer.class,
                () -> context.getBean(AuditServiceImpl.class).ingressConsumer());
        context.refresh();
        return context;
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Expected an asynchronous audit step");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
