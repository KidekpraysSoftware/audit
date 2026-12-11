package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.kidekdev.springaudit.delivery.Lane;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

final class Cluster {
    private static final int LIVE_LIMIT = 32;
    private static final int RECOVERY_LIMIT = 16;
    private static final CircuitBreakerConfig BREAKER = CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(4).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(10))
            .permittedNumberOfCallsInHalfOpenState(1)
            .ignoreExceptions(RecordTooLargeException.class, SerializationException.class)
            .build();

    private final String topic;
    private final DefaultKafkaProducerFactory<String, JsonNode> producerFactory;
    private final KafkaTemplate<String, JsonNode> kafkaTemplate;
    private final CircuitBreaker breaker;
    private final Semaphore live = new Semaphore(LIVE_LIMIT);
    private final Semaphore recovery = new Semaphore(RECOVERY_LIMIT);
    private final ExecutorService calls;

    Cluster(String name, String topic, DefaultKafkaProducerFactory<String, JsonNode> producerFactory) {
        this.topic = topic;
        this.producerFactory = producerFactory;
        kafkaTemplate = new KafkaTemplate<>(producerFactory);
        kafkaTemplate.setProducerListener(null);
        producerFactory.createProducer().close();
        breaker = CircuitBreaker.of(name, BREAKER);
        calls = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("audit-kafka-" + name + "-", 0).factory());
    }

    Attempt send(UUID id, JsonNode payload, Lane lane, CompletableFuture<Void> result) {
        Semaphore slots = slots(lane);
        if (!slots.tryAcquire()) {
            return breaker.getState() == CircuitBreaker.State.CLOSED ? Attempt.SATURATED : Attempt.UNAVAILABLE;
        }
        if (!breaker.tryAcquirePermission()) {
            slots.release();
            return Attempt.UNAVAILABLE;
        }
        long start = System.nanoTime();
        AtomicBoolean completed = new AtomicBoolean();
        try {
            calls.execute(() -> {
                try {
                    kafkaTemplate.send(topic, id.toString(), payload)
                            .whenComplete((sent, error) -> complete(result, error, slots, start, completed));
                } catch (RuntimeException error) {
                    complete(result, error, slots, start, completed);
                }
            });
        } catch (RuntimeException error) {
            complete(result, error, slots, start, completed);
        }
        return Attempt.STARTED;
    }

    private void complete(CompletableFuture<Void> result, Throwable error, Semaphore slots, long start,
                          AtomicBoolean completed) {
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

    private Semaphore slots(Lane lane) {
        return lane == Lane.LIVE ? live : recovery;
    }

    int remaining(Lane lane) {
        int slots = slots(lane).availablePermits();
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

    int inFlight() {
        return LIVE_LIMIT + RECOVERY_LIMIT - live.availablePermits() - recovery.availablePermits();
    }

    void close(Duration timeout) {
        calls.shutdownNow();
        long deadline = System.nanoTime() + timeout.toNanos();
        try {
            calls.awaitTermination(timeout.toNanos(), NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            int remainingSeconds = (int) Math.min(Integer.MAX_VALUE, NANOSECONDS.toSeconds(
                    Math.max(0, deadline - System.nanoTime())));
            producerFactory.setPhysicalCloseTimeout(remainingSeconds);
            try {
                kafkaTemplate.destroy();
            } finally {
                producerFactory.destroy();
            }
        }
    }
}
