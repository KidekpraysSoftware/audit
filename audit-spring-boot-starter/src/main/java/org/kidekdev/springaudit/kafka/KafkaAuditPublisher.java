package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lombok.extern.slf4j.Slf4j;
import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.enums.Attempt;
import org.kidekdev.springaudit.enums.Lane;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

@Slf4j
@ConditionOnAuditEnabled
public final class KafkaAuditPublisher implements AuditPublisher {
    private final Duration recoveryTimeout;
    private final KafkaTemplate<String, JsonNode> mainKafkaTemplate;
    private final KafkaTemplate<String, JsonNode> reserveKafkaTemplate;
    private final CircuitBreaker mainBreaker;
    private final CircuitBreaker reserveBreaker;
    private final Semaphore mainLiveSlots;
    private final Semaphore mainRecoverySlots;
    private final Semaphore reserveLiveSlots;
    private final Semaphore reserveRecoverySlots;
    private final int totalPermits;
    private final ExecutorService mainCalls;
    private final ExecutorService reserveCalls;
    private volatile boolean closing;

    public KafkaAuditPublisher(@Qualifier("mainKafkaTemplate") KafkaTemplate<String, JsonNode> mainKafkaTemplate,
                               @Qualifier("reserveKafkaTemplate") KafkaTemplate<String, JsonNode> reserveKafkaTemplate,
                               @Qualifier("mainCircuitBreaker") CircuitBreaker mainBreaker,
                               @Qualifier("reserveCircuitBreaker") CircuitBreaker reserveBreaker,
                               @Qualifier("mainKafkaExecutor") ExecutorService mainCalls,
                               @Qualifier("reserveKafkaExecutor") ExecutorService reserveCalls,
                               @Qualifier("mainLiveSlots") Semaphore mainLiveSlots,
                               @Qualifier("mainRecoverySlots") Semaphore mainRecoverySlots,
                               @Qualifier("reserveLiveSlots") Semaphore reserveLiveSlots,
                               @Qualifier("reserveRecoverySlots") Semaphore reserveRecoverySlots,
                               @Qualifier("kafkaRecoveryTimeout") Duration recoveryTimeout) {
        this.mainKafkaTemplate = mainKafkaTemplate;
        this.reserveKafkaTemplate = reserveKafkaTemplate;
        this.mainBreaker = mainBreaker;
        this.reserveBreaker = reserveBreaker;
        this.mainCalls = mainCalls;
        this.reserveCalls = reserveCalls;
        this.mainLiveSlots = mainLiveSlots;
        this.mainRecoverySlots = mainRecoverySlots;
        this.reserveLiveSlots = reserveLiveSlots;
        this.reserveRecoverySlots = reserveRecoverySlots;
        totalPermits = availablePermits();
        this.recoveryTimeout = recoveryTimeout;
    }

    @Override
    public Optional<CompletionStage<Void>> send(UUID id, JsonNode payload, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var mainResult = new CompletableFuture<Void>();
        Semaphore slots = lane == Lane.LIVE ? mainLiveSlots : mainRecoverySlots;
        return switch (trySend(mainKafkaTemplate, mainBreaker, slots, mainCalls, id, payload, mainResult)) {
            case STARTED -> Optional.of(mainResult.exceptionallyCompose(failure -> sendToReserve(id, payload, lane)
                    .orElseGet(() -> CompletableFuture.failedFuture(failure))));
            case UNAVAILABLE -> sendToReserve(id, payload, lane);
            case SATURATED -> Optional.empty();
        };
    }

    private Optional<CompletionStage<Void>> sendToReserve(UUID id, JsonNode payload, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var reserveResult = new CompletableFuture<Void>();
        Semaphore slots = lane == Lane.LIVE ? reserveLiveSlots : reserveRecoverySlots;
        return trySend(reserveKafkaTemplate, reserveBreaker, slots, reserveCalls, id, payload, reserveResult) == Attempt.STARTED
                ? Optional.of(reserveResult)
                : Optional.empty();
    }

    private static Attempt trySend(KafkaTemplate<String, JsonNode> template, CircuitBreaker breaker, Semaphore slots,
                                   ExecutorService calls, UUID id, JsonNode payload, CompletableFuture<Void> result) {
        if (!slots.tryAcquire()) {
            return breaker.getState() == CircuitBreaker.State.CLOSED ? Attempt.SATURATED : Attempt.UNAVAILABLE;
        }
        if (!breaker.tryAcquirePermission()) {
            slots.release();
            return Attempt.UNAVAILABLE;
        }
        long start = System.nanoTime();
        var completed = new AtomicBoolean();
        try {
            calls.execute(() -> {
                try {
                    template.sendDefault(id.toString(), payload)
                            .whenComplete((sent, error) -> complete(result, error, breaker, slots, start, completed));
                } catch (RuntimeException error) {
                    complete(result, error, breaker, slots, start, completed);
                }
            });
        } catch (RuntimeException error) {
            complete(result, error, breaker, slots, start, completed);
        }
        return Attempt.STARTED;
    }

    private static void complete(CompletableFuture<Void> result, Throwable error, CircuitBreaker breaker,
                                 Semaphore slots, long start, AtomicBoolean completed) {
        if (!completed.compareAndSet(false, true)) {
            return;
        }
        long elapsed = System.nanoTime() - start;
        if (error == null) {
            breaker.onSuccess(elapsed, NANOSECONDS);
            slots.release();
            result.complete(null);
        } else {
            Throwable cause = error instanceof KafkaException && error.getCause() != null ? error.getCause() : error;
            breaker.onError(elapsed, NANOSECONDS, cause);
            slots.release();
            result.completeExceptionally(cause);
        }
    }

    @Override
    public int remaining(Lane lane) {
        int mainSlots = remaining(mainBreaker, lane == Lane.LIVE ? mainLiveSlots : mainRecoverySlots);
        return mainSlots > 0 ? mainSlots : remaining(reserveBreaker, lane == Lane.LIVE ? reserveLiveSlots : reserveRecoverySlots);
    }

    private static int remaining(CircuitBreaker breaker, Semaphore permits) {
        int slots = permits.availablePermits();
        if (slots == 0 || breaker.getState() == CircuitBreaker.State.CLOSED) {
            return slots;
        }
        // Let the recovery poller trigger half-open on demand, even with no incoming events.
        if (!breaker.tryAcquirePermission()) {
            return 0;
        }
        breaker.releasePermission();
        return 1;
    }

    @Override
    public int inFlight() {
        return totalPermits - availablePermits();
    }

    private int availablePermits() {
        return mainLiveSlots.availablePermits() + mainRecoverySlots.availablePermits()
                + reserveLiveSlots.availablePermits() + reserveRecoverySlots.availablePermits();
    }

    @Override
    public Duration recoveryTimeout() {
        return recoveryTimeout;
    }

    @Override
    public void close(Duration timeout) {
        closing = true;
        Duration perCluster = timeout.dividedBy(2);
        try {
            closeCalls(mainKafkaTemplate, mainCalls, perCluster);
        } finally {
            closeCalls(reserveKafkaTemplate, reserveCalls, perCluster);
        }
    }

    private static void closeCalls(KafkaTemplate<String, JsonNode> template, ExecutorService calls, Duration timeout) {
        calls.shutdownNow();
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            if (!calls.awaitTermination(timeout.toNanos(), NANOSECONDS)) {
                log.warn("Kafka send executor for topic {} did not stop within {}", template.getDefaultTopic(), timeout);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (template.getProducerFactory() instanceof DefaultKafkaProducerFactory<?, ?> factory) {
                int remainingSeconds = (int) Math.min(Integer.MAX_VALUE, NANOSECONDS.toSeconds(
                        Math.max(0, deadline - System.nanoTime())));
                factory.setPhysicalCloseTimeout(remainingSeconds);
            }
        }
    }
}
