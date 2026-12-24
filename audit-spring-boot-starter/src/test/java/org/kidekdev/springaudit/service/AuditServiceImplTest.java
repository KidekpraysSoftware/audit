package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.mapper.AuditMessageMapperImpl;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AuditServiceImplTest {
    @Test
    @SuppressWarnings("unchecked")
    void kafkaBackupPersistsPressureFlushAndUnconfirmedShutdownMessage() throws Exception {
        var config = new AuditProperties();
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
        var queued = IntStream.range(0, 300).mapToObj(index -> new TestAuditEvent()).toList();
        CompletionStage<Void> shutdownReceipt;
        try (var context = context(() -> new AuditServiceImpl(config, backup, publisher, new AuditMessageMapperImpl(),
                new QueueChannel(config.getCapacity()), objectMapper))) {
            var audit = context.getBean(AuditService.class);
            shutdownReceipt = audit.audit(inFlight);
            try {
                await(enteredDispatch);
                var receipts = assertTimeoutPreemptively(Duration.ofSeconds(2),
                        () -> queued.stream().map(audit::audit).map(CompletionStage::toCompletableFuture).toList());
                releaseDispatch.countDown();
                verify(template, timeout(5_000)).sendDefault(eq(queued.getFirst().id().toString()), any(JsonNode.class));
                assertTrue(receipts.stream().noneMatch(CompletableFuture::isDone));
                backupAck.complete(null);
                CompletableFuture.allOf(receipts.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
                for (var event : queued) {
                    verify(template).sendDefault(eq(event.id().toString()), any(JsonNode.class));
                }
                assertEquals(queued.size(), audit.stats().backupKafkaAccepted());
                assertFalse(shutdownReceipt.toCompletableFuture().isDone());
            } finally {
                releaseDispatch.countDown();
                backupAck.complete(null);
            }
        }
        shutdownReceipt.toCompletableFuture().get(5, TimeUnit.SECONDS);
        verify(template).sendDefault(eq(inFlight.id().toString()), any(JsonNode.class));
        assertEquals(1, publisher.sends.get());
    }

    private static AnnotationConfigApplicationContext context(Supplier<AuditServiceImpl> service) {
        var context = new AnnotationConfigApplicationContext();
        TestPropertyValues.of("audit.enabled=true").applyTo(context);
        context.register(IntegrationSupport.class);
        context.registerBean("auditService", AuditServiceImpl.class, service,
                definition -> definition.setDestroyMethodName(""));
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
