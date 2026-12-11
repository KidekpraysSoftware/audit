package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.kidekdev.springaudit.delivery.AuditPublisher;
import org.kidekdev.springaudit.delivery.Lane;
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
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

public final class KafkaAuditPublisher implements AuditPublisher {
    private static final int LIVE_LIMIT = 32;
    private static final int RECOVERY_LIMIT = 16;
    private static final CircuitBreakerConfig BREAKER_CONFIG = CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(4).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(10))
            .permittedNumberOfCallsInHalfOpenState(1)
            .ignoreExceptions(RecordTooLargeException.class, SerializationException.class)
            .build();

    private final Duration recoveryTimeout;
    private final KafkaTemplate<String, JsonNode> mainKafkaTemplate;
    private final KafkaTemplate<String, JsonNode> reserveKafkaTemplate;
    private final CircuitBreaker mainBreaker = CircuitBreaker.of("main", BREAKER_CONFIG);
    private final CircuitBreaker reserveBreaker = CircuitBreaker.of("reserve", BREAKER_CONFIG);
    private final Semaphore mainLiveSlots = new Semaphore(LIVE_LIMIT);
    private final Semaphore mainRecoverySlots = new Semaphore(RECOVERY_LIMIT);
    private final Semaphore reserveLiveSlots = new Semaphore(LIVE_LIMIT);
    private final Semaphore reserveRecoverySlots = new Semaphore(RECOVERY_LIMIT);
    private final ExecutorService mainCalls = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("audit-kafka-main-", 0).factory());
    private final ExecutorService reserveCalls = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("audit-kafka-reserve-", 0).factory());
    private volatile boolean closing;

    public KafkaAuditPublisher(@Qualifier("mainKafkaTemplate") KafkaTemplate<String, JsonNode> mainKafkaTemplate,
                               @Qualifier("reserveKafkaTemplate") KafkaTemplate<String, JsonNode> reserveKafkaTemplate) {
        this.mainKafkaTemplate = mainKafkaTemplate;
        this.reserveKafkaTemplate = reserveKafkaTemplate;
        recoveryTimeout = Duration.ofMillis(sendBudgetMillis(mainKafkaTemplate) + sendBudgetMillis(reserveKafkaTemplate) + 1_000);
    }

    private static long sendBudgetMillis(KafkaTemplate<String, JsonNode> template) {
        var settings = template.getProducerFactory().getConfigurationProperties();
        return ((Number) settings.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)).longValue()
                + ((Number) settings.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)).longValue();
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
        return 2 * (LIVE_LIMIT + RECOVERY_LIMIT)
                - mainLiveSlots.availablePermits() - mainRecoverySlots.availablePermits()
                - reserveLiveSlots.availablePermits() - reserveRecoverySlots.availablePermits();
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
            calls.awaitTermination(timeout.toNanos(), NANOSECONDS);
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
