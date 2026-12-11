package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

public interface AuditPublisher {
    Optional<CompletionStage<Void>> send(SerializedAuditMessage message, Lane lane);

    int remaining(Lane lane);

    int inFlight();

    default Duration recoveryTimeout() {
        return Duration.ofSeconds(11);
    }

    void close(Duration timeout);
}
