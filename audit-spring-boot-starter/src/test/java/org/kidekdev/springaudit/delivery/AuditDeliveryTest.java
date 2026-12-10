package org.kidekdev.springaudit.delivery;

import org.junit.jupiter.api.Test;
import org.kidekdev.springaudit.api.AuditEvent;
import org.kidekdev.springaudit.api.AuditService;
import org.kidekdev.springaudit.config.AuditProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.config.EnableIntegration;
import org.springframework.integration.endpoint.PollingConsumer;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class AuditDeliveryTest {
    @EnableIntegration
    static class IntegrationSupport {
    }

    @Test
    void flushesTheWholeIngressSnapshotAt300WithoutWaitingOnCallingThread() throws Exception {
        var dispatchEntered = new CountDownLatch(1);
        var releaseDispatch = new CountDownLatch(1);
        var dbEntered = new CountDownLatch(1);
        var releaseDb = new CountDownLatch(1);
        var db = new MemoryRepository() {
            @Override
            public void saveBatch(List<AuditRecord> events) {
                dbEntered.countDown();
                await(releaseDb);
                super.saveBatch(events);
            }
        };
        var publisher = new ControlledPublisher() {
            @Override
            public Optional<CompletionStage<Void>> send(AuditRecord event, Lane lane) {
                dispatchEntered.countDown();
                await(releaseDispatch);
                return super.send(event, lane);
            }
        };
        try (var context = context(db, publisher)) {
            var audit = context.getBean(AuditService.class);
            try {
                var inFlight = audit.audit(event());
                await(dispatchEntered);
                var events = IntStream.range(0, 300).mapToObj(index -> event()).toList();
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
        var event = event();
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
        var context = new AnnotationConfigApplicationContext();
        context.register(IntegrationSupport.class);
        context.registerBean("auditService", AuditDelivery.class,
                () -> new AuditDelivery(config, db, publisher, new QueueChannel(config.getCapacity())),
                definition -> ((org.springframework.beans.factory.support.AbstractBeanDefinition) definition).setDestroyMethodName(""));
        context.registerBean("auditIngressConsumer", PollingConsumer.class,
                () -> context.getBean(AuditDelivery.class).ingressConsumer());
        context.refresh();
        return context;
    }

    private static AuditEvent event() {
        return new AuditEvent(UUID.randomUUID(), Instant.now(), "test", new byte[]{1}) {};
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Expected an asynchronous audit step");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static class ControlledPublisher implements AuditPublisher {
        final CompletableFuture<Void> result = new CompletableFuture<>();
        final CountDownLatch sent = new CountDownLatch(1);
        final AtomicInteger sends = new AtomicInteger();

        @Override
        public Optional<CompletionStage<Void>> send(AuditRecord event, Lane lane) {
            sends.incrementAndGet();
            sent.countDown();
            return Optional.of(result);
        }

        @Override
        public int remaining(Lane lane) {
            return 0;
        }

        @Override
        public int inFlight() {
            return sends.get() > 0 && !result.isDone() ? 1 : 0;
        }

        @Override
        public void close(Duration timeout) {
        }
    }

    private static class MemoryRepository implements AuditRepository {
        final Set<UUID> ids = ConcurrentHashMap.newKeySet();

        @Override
        public void saveBatch(List<AuditRecord> events) {
            events.forEach(event -> ids.add(event.id()));
        }

        @Override
        public Claim claim(int limit, Duration lease) {
            throw new AssertionError("Recovery must be paused in this test");
        }

        @Override
        public int finish(UUID token, Map<UUID, Delivery> outcomes) {
            throw new AssertionError("Recovery must be paused in this test");
        }
    }
}
