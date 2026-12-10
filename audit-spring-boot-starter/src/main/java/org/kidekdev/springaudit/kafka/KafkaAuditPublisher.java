package org.kidekdev.springaudit.kafka;

import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.delivery.AuditPublisher;
import org.kidekdev.springaudit.delivery.AuditRecord;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public final class KafkaAuditPublisher implements AuditPublisher {
    private static final int LIVE_LIMIT = 32;
    private static final int RECOVERY_LIMIT = 16;
    private static final CircuitBreakerConfig BREAKER = CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(4).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(10))
            .permittedNumberOfCallsInHalfOpenState(1)
            .ignoreExceptions(RecordTooLargeException.class, SerializationException.class)
            .build();

    private final String topic;
    private final long maxBlockMillis;
    private final int deliveryTimeoutMillis;
    private final Cluster main;
    private final Cluster reserve;
    private volatile boolean closing;

    public KafkaAuditPublisher(AuditProperties config) {
        this(config, settings -> new KafkaProducer<>(settings, new StringSerializer(), new ByteArraySerializer()));
    }

    KafkaAuditPublisher(AuditProperties config, Function<Map<String, Object>, Producer<String, byte[]>> producerFactory) {
        topic = config.getTopic();
        maxBlockMillis = config.getKafkaMaxBlock().toMillis();
        deliveryTimeoutMillis = Math.toIntExact(config.getKafkaDeliveryTimeout().toMillis());
        main = new Cluster("main", config.getMainBootstrapServers(), config.getMainProperties(), producerFactory);
        try {
            reserve = new Cluster("reserve", config.getReserveBootstrapServers(), config.getReserveProperties(), producerFactory);
        } catch (RuntimeException e) {
            main.close(Duration.ZERO);
            throw e;
        }
    }

    @Override
    public Optional<CompletionStage<Void>> send(AuditRecord event, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var mainResult = new CompletableFuture<Void>();
        return switch (main.send(event, lane, mainResult)) {
            case STARTED -> Optional.of(mainResult.exceptionallyCompose(failure -> sendToReserve(event, lane)
                    .orElseGet(() -> CompletableFuture.failedFuture(failure))));
            case UNAVAILABLE -> sendToReserve(event, lane);
            case SATURATED -> Optional.empty();
        };
    }

    private Optional<CompletionStage<Void>> sendToReserve(AuditRecord event, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var reserveResult = new CompletableFuture<Void>();
        return reserve.send(event, lane, reserveResult) == Attempt.STARTED ? Optional.of(reserveResult) : Optional.empty();
    }

    @Override
    public int remaining(Lane lane) {
        int mainSlots = main.remaining(lane);
        return mainSlots > 0 ? mainSlots : reserve.remaining(lane);
    }

    @Override
    public int inFlight() {
        return main.inFlight() + reserve.inFlight();
    }

    @Override
    public Duration recoveryTimeout() {
        return Duration.ofMillis(2L * (maxBlockMillis + deliveryTimeoutMillis) + 1_000);
    }

    @Override
    public void close(Duration timeout) {
        closing = true;
        Duration perCluster = timeout.dividedBy(2);
        try {
            main.close(perCluster);
        } finally {
            reserve.close(perCluster);
        }
    }

    private enum Attempt { STARTED, UNAVAILABLE, SATURATED }

    private final class Cluster {
        private final Producer<String, byte[]> producer;
        private final CircuitBreaker breaker;
        private final Semaphore live = new Semaphore(LIVE_LIMIT);
        private final Semaphore recovery = new Semaphore(RECOVERY_LIMIT);
        private final ExecutorService calls;

        Cluster(String name, String bootstrapServers, Map<String, String> properties,
                Function<Map<String, Object>, Producer<String, byte[]>> producerFactory) {
            var settings = new HashMap<String, Object>(properties);
            settings.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            settings.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
            settings.put(ProducerConfig.ACKS_CONFIG, "all");
            settings.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
            settings.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
            settings.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlockMillis);
            settings.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.min(3_000, deliveryTimeoutMillis - 5));
            settings.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeoutMillis);
            settings.put(ProducerConfig.LINGER_MS_CONFIG, 5);
            settings.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, 16L * 1024 * 1024);
            producer = producerFactory.apply(settings);
            breaker = CircuitBreaker.of(name, BREAKER);
            calls = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("audit-kafka-" + name + "-", 0).factory());
        }

        Attempt send(AuditRecord event, Lane lane, CompletableFuture<Void> result) {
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
                        ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, event.id().toString(), event.payload());
                        record.headers().add("audit-event-type", event.type().getBytes(UTF_8));
                        record.headers().add("audit-occurred-at", event.occurredAt().toString().getBytes(UTF_8));
                        producer.send(record, (metadata, error) -> complete(result, error, slots, start, completed));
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
                breaker.onError(elapsed, NANOSECONDS, error);
                slots.release();
                result.completeExceptionally(error);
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
            producer.close(timeout);
        }
    }
}
