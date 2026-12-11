package org.kidekdev.springaudit.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.kidekdev.springaudit.delivery.AuditPublisher;
import org.kidekdev.springaudit.delivery.Lane;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class KafkaAuditPublisher implements AuditPublisher {
    private final Duration recoveryTimeout;
    private final Cluster main;
    private final Cluster reserve;
    private volatile boolean closing;

    public KafkaAuditPublisher(@Qualifier("mainKafkaTemplate") KafkaTemplate<String, JsonNode> mainKafkaTemplate,
                               @Qualifier("reserveKafkaTemplate") KafkaTemplate<String, JsonNode> reserveKafkaTemplate) {
        recoveryTimeout = Duration.ofMillis(sendBudgetMillis(mainKafkaTemplate) + sendBudgetMillis(reserveKafkaTemplate) + 1_000);
        main = new Cluster("main", mainKafkaTemplate);
        reserve = new Cluster("reserve", reserveKafkaTemplate);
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
