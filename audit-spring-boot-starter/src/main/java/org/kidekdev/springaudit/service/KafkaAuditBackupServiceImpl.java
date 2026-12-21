package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.enums.Lane;
import org.kidekdev.springaudit.kafka.AuditPublisher;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntConsumer;

@Slf4j
@Service
@ConditionOnAuditEnabled
@ConditionalOnProperty(prefix = "audit", name = "backup-mode", havingValue = "kafka")
public final class KafkaAuditBackupServiceImpl implements AuditBackupService {
    private final KafkaTemplate<String, JsonNode> template;
    private final KafkaMessageListenerContainer<String, String> consumer;
    private final AuditPublisher publisher;
    private final ObjectMapper objectMapper;
    private final Executor writes;
    private final CountDownLatch recoveryStopped = new CountDownLatch(1);

    public KafkaAuditBackupServiceImpl(@Qualifier("backupKafkaTemplate") KafkaTemplate<String, JsonNode> template,
                                       @Qualifier("backupKafkaConsumer") KafkaMessageListenerContainer<String, String> consumer,
                                       AuditPublisher publisher, ObjectMapper objectMapper,
                                       @Qualifier("backupKafkaExecutor") Executor writes) {
        this.template = template;
        this.consumer = consumer;
        this.publisher = publisher;
        this.objectMapper = objectMapper;
        this.writes = writes;
    }

    @Override
    public Map<UUID, CompletableFuture<Void>> saveFailed(Map<UUID, JsonNode> messages) {
        var results = new LinkedHashMap<UUID, CompletableFuture<Void>>();
        messages.forEach((id, payload) -> {
            try {
                // KafkaTemplate can block on metadata. Start the writes independently within the ingress batch.
                var send = CompletableFuture.supplyAsync(() -> template.sendDefault(id.toString(), payload), writes);
                results.put(id, send.thenCompose(result -> result).thenAccept(ignored -> {}));
            } catch (RejectedExecutionException error) {
                results.put(id, CompletableFuture.failedFuture(error));
            }
        });
        return results;
    }

    @Override
    public Optional<CompletionStage<Void>> sendToAudit(UUID id, JsonNode payload, Lane lane) {
        return publisher.send(id, payload, lane);
    }

    @Override
    public void startRecovery(IntConsumer onDelivered) {
        consumer.setupMessageListener((AcknowledgingMessageListener<String, String>) (record, ack) -> {
            recover(record, ack);
            onDelivered.accept(1);
        });
    }

    private void recover(ConsumerRecord<String, String> record, Acknowledgment ack) {
        UUID id;
        JsonNode payload;
        try {
            id = UUID.fromString(record.key());
            payload = objectMapper.readTree(record.value());
            if (payload == null || !payload.isObject()) {
                throw new IllegalArgumentException("Expected an audit JSON object");
            }
        } catch (JsonProcessingException | IllegalArgumentException | NullPointerException error) {
            throw new IllegalStateException("Invalid backup audit record at " + record.topic() + "-"
                    + record.partition() + " offset " + record.offset(), error);
        }

        var send = sendToAudit(id, payload, Lane.RECOVERY)
                .orElseThrow(() -> new IllegalStateException("No audit Kafka available for " + id));
        try {
            send.toCompletableFuture().get(publisher.recoveryTimeout().toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while replaying audit message " + id, error);
        } catch (ExecutionException | TimeoutException error) {
            throw new IllegalStateException("Audit Kafka did not acknowledge replay of " + id, error);
        }
        ack.acknowledge();
    }

    @Override
    public void stopRecovery() {
        consumer.stop(recoveryStopped::countDown);
    }

    @Override
    public void awaitRecovery(Duration timeout) throws InterruptedException {
        if (!recoveryStopped.await(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
            log.warn("Backup Kafka consumer did not stop within {}", timeout);
        }
    }
}
