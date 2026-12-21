package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.databind.JsonNode;
import org.kidekdev.springaudit.enums.Lane;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.IntConsumer;

public interface AuditBackupService {
    /** Saves rejected audit messages and reports durability for each UUID. */
    Map<UUID, CompletableFuture<Void>> saveFailed(Map<UUID, JsonNode> messages);

    /** Sends to Main, with Reserve as the fallback. */
    Optional<CompletionStage<Void>> sendToAudit(UUID id, JsonNode payload, Lane lane);

    void startRecovery(IntConsumer onDelivered);

    void stopRecovery();

    void awaitRecovery(Duration timeout) throws InterruptedException;
}
