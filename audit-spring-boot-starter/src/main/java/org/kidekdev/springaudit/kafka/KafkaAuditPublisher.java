package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.delivery.AuditPublisher;
import org.kidekdev.springaudit.delivery.Lane;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

public final class KafkaAuditPublisher implements AuditPublisher {
    private final Duration recoveryTimeout;
    private final Cluster main;
    private final Cluster reserve;
    private volatile boolean closing;

    public KafkaAuditPublisher(AuditProperties config) {
        this(config, null);
    }

    public KafkaAuditPublisher(AuditProperties config, SslBundles sslBundles) {
        this(config, sslBundles, settings -> new DefaultKafkaProducerFactory<>(
                settings, new StringSerializer(), new JsonSerializer<JsonNode>().noTypeInfo(), false));
    }

    KafkaAuditPublisher(AuditProperties config, SslBundles sslBundles,
                        Function<Map<String, Object>, DefaultKafkaProducerFactory<String, JsonNode>> producerFactory) {
        var mainSettings = producerSettings("main", config.getMainKafka(), sslBundles);
        var reserveSettings = producerSettings("reserve", config.getReserveKafka(), sslBundles);
        recoveryTimeout = Duration.ofMillis(sendBudgetMillis(mainSettings) + sendBudgetMillis(reserveSettings) + 1_000);
        main = new Cluster("main", config.getMainKafka().getTemplate().getDefaultTopic(), producerFactory.apply(mainSettings));
        try {
            reserve = new Cluster("reserve", config.getReserveKafka().getTemplate().getDefaultTopic(),
                    producerFactory.apply(reserveSettings));
        } catch (RuntimeException e) {
            main.close(Duration.ZERO);
            throw e;
        }
    }

    private static Map<String, Object> producerSettings(String name, KafkaProperties kafka, SslBundles sslBundles) {
        var settings = kafka.buildProducerProperties(sslBundles);
        var servers = (List<?>) ConfigDef.parseType(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                settings.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG), ConfigDef.Type.LIST);
        if (servers == null || servers.isEmpty() || !StringUtils.hasText(kafka.getTemplate().getDefaultTopic())) {
            throw new IllegalArgumentException("Set bootstrap-servers and template.default-topic for audit." + name + "-kafka");
        }

        long maxBlock = millis(settings, ProducerConfig.MAX_BLOCK_MS_CONFIG, 1_000);
        long deliveryTimeout = millis(settings, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 8_000);
        long linger = millis(settings, ProducerConfig.LINGER_MS_CONFIG, 5);
        if (maxBlock < 1 || maxBlock > 60_000 || deliveryTimeout < 1_000 || deliveryTimeout > 120_000) {
            throw new IllegalArgumentException("Invalid producer timeouts for audit." + name + "-kafka");
        }

        settings.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        settings.put(ProducerConfig.ACKS_CONFIG, "all");
        settings.putIfAbsent(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        settings.putIfAbsent(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        settings.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlock);
        settings.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) deliveryTimeout);
        settings.put(ProducerConfig.LINGER_MS_CONFIG, linger);
        settings.putIfAbsent(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) Math.clamp(deliveryTimeout - linger, 1, 3_000));
        settings.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, 16L * 1024 * 1024);
        return settings;
    }

    private static long millis(Map<String, Object> settings, String key, long defaultValue) {
        return (long) ConfigDef.parseType(key, settings.getOrDefault(key, defaultValue), ConfigDef.Type.LONG);
    }

    private static long sendBudgetMillis(Map<String, Object> settings) {
        return (long) settings.get(ProducerConfig.MAX_BLOCK_MS_CONFIG) + (int) settings.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG);
    }

    @Override
    public Optional<CompletionStage<Void>> send(UUID id, JsonNode payload, Lane lane) {
        if (closing) {
            return Optional.empty();
        }
        var mainResult = new CompletableFuture<Void>();
        return switch (main.send(id, payload, lane, mainResult)) {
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
        return reserve.send(id, payload, lane, reserveResult) == Attempt.STARTED ? Optional.of(reserveResult) : Optional.empty();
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
        return recoveryTimeout;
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
