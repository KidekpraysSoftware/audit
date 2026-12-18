package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.IntConsumer;

public final class DatabaseAuditBackupService implements AuditBackupService {
    private final AuditRepository repository;
    private final AuditPublisher publisher;
    private final ObjectMapper json;
    private final Duration lease;
    private RecoveryWorker recovery;

    public DatabaseAuditBackupService(AuditRepository repository, AuditPublisher publisher,
                                      ObjectMapper json, Duration lease) {
        this.repository = repository;
        this.publisher = publisher;
        this.json = json;
        this.lease = lease;
    }

    @Override
    public Map<UUID, CompletableFuture<Void>> saveFailed(Map<UUID, JsonNode> messages) {
        repository.saveBatch(messages);
        var results = new LinkedHashMap<UUID, CompletableFuture<Void>>();
        var acknowledged = CompletableFuture.<Void>completedFuture(null);
        messages.keySet().forEach(id -> results.put(id, acknowledged));
        return results;
    }

    @Override
    public Optional<CompletionStage<Void>> sendToAudit(UUID id, JsonNode payload, Lane lane) {
        return publisher.send(id, payload, lane);
    }

    @Override
    public void startRecovery(IntConsumer onDelivered) {
        recovery = new RecoveryWorker(repository, publisher, json, lease, onDelivered);
        recovery.start();
    }

    @Override
    public void stopRecovery() {
        recovery.close();
    }

    @Override
    public void awaitRecovery(Duration timeout) throws InterruptedException {
        recovery.awaitTermination(timeout);
    }
}
