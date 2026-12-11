package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.api.AuditEvent;
import org.kidekdev.springaudit.api.AuditService;
import org.kidekdev.springaudit.config.AuditProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class AuditDeliveryTest {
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

    private static AnnotationConfigApplicationContext context(AuditRepository db, AuditPublisher publisher) {
        var config = new AuditProperties();
        config.setShutdownTimeout(Duration.ofSeconds(2));
        var writer = JsonMapper.builder().addModule(new JavaTimeModule()).build().writer();
        var context = new AnnotationConfigApplicationContext();
        context.register(IntegrationSupport.class);
        context.registerBean("auditService", AuditDelivery.class,
                () -> new AuditDelivery(config, db, publisher, new QueueChannel(config.getCapacity()), writer, "test"),
                definition -> ((org.springframework.beans.factory.support.AbstractBeanDefinition) definition).setDestroyMethodName(""));
        context.registerBean("auditIngressConsumer", PollingConsumer.class,
                () -> context.getBean(AuditDelivery.class).ingressConsumer());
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
