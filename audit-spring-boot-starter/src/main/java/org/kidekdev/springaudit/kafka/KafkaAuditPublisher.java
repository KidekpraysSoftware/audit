package org.kidekdev.springaudit.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.delivery.AuditPublisher;
import org.kidekdev.springaudit.delivery.Lane;
import org.kidekdev.springaudit.delivery.SerializedAuditMessage;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

public final class KafkaAuditPublisher implements AuditPublisher {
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
        main = createCluster("main", config.getMainBootstrapServers(), config.getMainProperties(), producerFactory);
        try {
            reserve = createCluster("reserve", config.getReserveBootstrapServers(), config.getReserveProperties(), producerFactory);
        } catch (RuntimeException e) {
            main.close(Duration.ZERO);
            throw e;
        }
    }

    private Cluster createCluster(String name, String bootstrapServers, Map<String, String> properties,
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
        return new Cluster(name, topic, producerFactory.apply(settings));
    }

    @Override
    public Optional<CompletionStage<Void>> send(SerializedAuditMessage message, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var mainResult = new CompletableFuture<Void>();
        return switch (main.send(message, lane, mainResult)) {
            case STARTED -> Optional.of(mainResult.exceptionallyCompose(failure -> sendToReserve(message, lane)
                    .orElseGet(() -> CompletableFuture.failedFuture(failure))));
            case UNAVAILABLE -> sendToReserve(message, lane);
            case SATURATED -> Optional.empty();
        };
    }

    private Optional<CompletionStage<Void>> sendToReserve(SerializedAuditMessage message, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var reserveResult = new CompletableFuture<Void>();
        return reserve.send(message, lane, reserveResult) == Attempt.STARTED ? Optional.of(reserveResult) : Optional.empty();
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
}
