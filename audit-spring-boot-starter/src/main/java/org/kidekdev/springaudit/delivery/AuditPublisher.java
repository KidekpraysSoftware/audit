package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

public interface AuditPublisher {
    Optional<CompletionStage<Void>> send(UUID id, JsonNode payload, Lane lane);

    int remaining(Lane lane);

    int inFlight();

    default Duration recoveryTimeout() {
        return Duration.ofSeconds(11);
    }

    void close(Duration timeout);
}
