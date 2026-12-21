package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.enums.Lane;
import org.kidekdev.springaudit.kafka.AuditPublisher;
import org.kidekdev.springaudit.persistence.AuditRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.IntConsumer;

@Service
@ConditionOnAuditEnabled
@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "db", matchIfMissing = true)
public final class AuditBackupServiceImpl implements AuditBackupService {
    private final AuditRepository repository;
    private final AuditPublisher publisher;
    private final ObjectMapper objectMapper;
    private final Duration lease;
    private RecoveryWorker recovery;

    public AuditBackupServiceImpl(AuditRepository repository, AuditPublisher publisher,
                                  ObjectMapper objectMapper, AuditProperties settings) {
        this.repository = repository;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
        lease = settings.getLease();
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
        recovery = new RecoveryWorker(repository, publisher, objectMapper, lease, onDelivered);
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
