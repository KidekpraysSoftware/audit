package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntConsumer;

import static org.kidekdev.springaudit.delivery.AuditPublisher.Lane.RECOVERY;
import static org.kidekdev.springaudit.delivery.AuditRepository.Delivery;

final class RecoveryWorker implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(RecoveryWorker.class.getName());

    private final AuditRepository repository;
    private final AuditPublisher publisher;
    private final Duration lease;
    private final Duration sendTimeout;
    private final IntConsumer onDelivered;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("audit-recovery").factory());
    private long nextPoll;

    RecoveryWorker(AuditRepository repository, AuditPublisher publisher, Duration lease, IntConsumer onDelivered) {
        this.repository = repository;
        this.publisher = publisher;
        sendTimeout = publisher.recoveryTimeout();
        Duration minimumLease = sendTimeout.plusSeconds(5);
        this.lease = lease.compareTo(minimumLease) < 0 ? minimumLease : lease;
        this.onDelivered = onDelivered;
    }

    void start() {
        executor.scheduleWithFixedDelay(this::poll, 0, 100, TimeUnit.MILLISECONDS);
    }

    private void poll() {
        int slots = publisher.remaining(RECOVERY);
        if (slots == 0 || (nextPoll != 0 && System.nanoTime() - nextPoll < 0)) {
            return;
        }
        try {
            var claim = repository.claim(Math.min(slots, 32), lease);
            if (claim.events().isEmpty()) {
                nextPoll = System.nanoTime() + Duration.ofSeconds(1).toNanos();
                return;
            }
            var sends = new LinkedHashMap<UUID, CompletableFuture<Delivery>>();
            for (AuditRecord event : claim.events()) {
                if (executor.isShutdown()) {
                    return;
                }
                CompletableFuture<Delivery> result = publisher.send(event, RECOVERY)
                        .map(send -> send.handle((ignored, error) -> error == null ? Delivery.ACKNOWLEDGED : Delivery.FAILED)
                                .toCompletableFuture())
                        .orElseGet(() -> CompletableFuture.completedFuture(Delivery.DEFERRED));
                sends.put(event.id(), result);
            }
            try {
                CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new))
                        .get(sendTimeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                LOG.log(System.Logger.Level.WARNING, "Kafka recovery acknowledgments exceeded the claim send budget");
            }
            var outcomes = new LinkedHashMap<UUID, Delivery>();
            sends.forEach((id, result) -> outcomes.put(id, result.getNow(Delivery.FAILED)));
            onDelivered.accept(repository.finish(claim.token(), outcomes));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            if (!executor.isShutdown()) {
                LOG.log(System.Logger.Level.WARNING, "Audit recovery failed: {0}", e.getClass().getSimpleName());
                nextPoll = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            }
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    void awaitTermination(Duration timeout) throws InterruptedException {
        executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }
}
