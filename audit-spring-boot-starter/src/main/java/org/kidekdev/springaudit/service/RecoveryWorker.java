package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.kidekdev.springaudit.enums.Delivery;
import org.kidekdev.springaudit.kafka.AuditPublisher;
import org.kidekdev.springaudit.persistence.AuditRepository;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntConsumer;

import static org.kidekdev.springaudit.enums.Lane.RECOVERY;

@Slf4j
final class RecoveryWorker implements AutoCloseable {
    private final AuditRepository repository;
    private final AuditPublisher publisher;
    private final ObjectMapper objectMapper;
    private final Duration lease;
    private final Duration sendTimeout;
    private final IntConsumer onDelivered;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon().name("audit-recovery").factory());
    private long nextPoll;

    RecoveryWorker(AuditRepository repository, AuditPublisher publisher, ObjectMapper objectMapper, Duration lease,
                   IntConsumer onDelivered) {
        this.repository = repository;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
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
            if (claim.bodies().isEmpty()) {
                nextPoll = System.nanoTime() + Duration.ofSeconds(1).toNanos();
                return;
            }
            var sends = new LinkedHashMap<UUID, CompletableFuture<Delivery>>();
            for (var entry : claim.bodies().entrySet()) {
                if (executor.isShutdown()) {
                    return;
                }
                sends.put(entry.getKey(), send(entry.getKey(), entry.getValue()));
            }
            try {
                CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new))
                        .get(sendTimeout.toNanos(), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                log.warn("Kafka recovery acknowledgments exceeded the claim send budget");
            }
            var outcomes = new LinkedHashMap<UUID, Delivery>();
            sends.forEach((id, result) -> outcomes.put(id, result.getNow(Delivery.FAILED)));
            onDelivered.accept(repository.finish(claim.token(), outcomes));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            if (!executor.isShutdown()) {
                log.warn("Audit recovery failed: {}", e.getClass().getSimpleName());
                nextPoll = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            }
        }
    }

    private CompletableFuture<Delivery> send(UUID id, String body) {
        JsonNode payload;
        try {
            payload = objectMapper.readTree(body);
            if (payload == null || !payload.isObject()) {
                throw new IllegalArgumentException("Expected an audit JSON object");
            }
        } catch (JsonProcessingException | IllegalArgumentException e) {
            log.warn("Invalid stored audit JSON for {}", id);
            return CompletableFuture.completedFuture(Delivery.FAILED);
        }
        return publisher.send(id, payload, RECOVERY)
                .map(send -> send.handle((ignored, error) -> error == null ? Delivery.ACKNOWLEDGED : Delivery.FAILED)
                        .toCompletableFuture())
                .orElseGet(() -> CompletableFuture.completedFuture(Delivery.DEFERRED));
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    void awaitTermination(Duration timeout) throws InterruptedException {
        if (!executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
            log.warn("Database recovery worker did not stop within {}", timeout);
        }
    }
}
