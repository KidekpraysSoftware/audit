package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.dto.AuditMessage;
import org.kidekdev.springaudit.dto.AuditStats;
import org.kidekdev.springaudit.enums.AuditCounter;
import org.kidekdev.springaudit.enums.BackupMode;
import org.kidekdev.springaudit.ingress.SpringAuditIngress;
import org.kidekdev.springaudit.kafka.AuditPublisher;
import org.kidekdev.springaudit.mapper.AuditMessageMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.kidekdev.springaudit.enums.AuditCounter.BACKUP_KAFKA_ACCEPTED;
import static org.kidekdev.springaudit.enums.AuditCounter.BACKUP_KAFKA_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_ACCEPTED;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_BATCHES;
import static org.kidekdev.springaudit.enums.AuditCounter.DATABASE_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.KAFKA_ACKNOWLEDGED;
import static org.kidekdev.springaudit.enums.AuditCounter.KAFKA_FAILURES;
import static org.kidekdev.springaudit.enums.AuditCounter.REJECTED;
import static org.kidekdev.springaudit.enums.Lane.LIVE;

@Slf4j
@Service("auditService")
@ConditionOnAuditEnabled
public final class AuditServiceImpl implements AuditService, AutoCloseable {
    private static final int MAX_MESSAGE_BYTES = 64 * 1024;

    private final AuditProperties config;
    private final AuditBackupService backupService;
    private final AuditPublisher publisher;
    private final boolean kafkaBackup;
    private final AuditMessageMapper auditMessageMapper;
    private final ObjectMapper objectMapper;
    private final SpringAuditIngress<Pending> ingress;
    private final ArrayBlockingQueue<Pending> backup;
    private final Future<?> writerTask;
    private final ExecutorService writer = Executors.newSingleThreadExecutor(
            Thread.ofPlatform().daemon().name("audit-backup-writer").factory());
    private final ExecutorService completions = Executors.newVirtualThreadPerTaskExecutor();
    private final Object admission = new Object();
    private final Set<Pending> pending = new HashSet<>();
    private final AuditStatistics statistics = new AuditStatistics();
    private volatile boolean accepting = true;
    private volatile boolean flushing;
    private volatile long flushDeadline;

    public AuditServiceImpl(AuditProperties config, AuditBackupService backupService, AuditPublisher publisher,
                            AuditMessageMapper auditMessageMapper,
                            @Qualifier("auditIngressChannel") QueueChannel channel, ObjectMapper objectMapper) {
        this.config = config;
        this.backupService = backupService;
        this.publisher = publisher;
        kafkaBackup = config.getBackupMode() == BackupMode.KAFKA;
        this.auditMessageMapper = auditMessageMapper;
        this.objectMapper = objectMapper;
        backup = new ArrayBlockingQueue<>(config.getCapacity());
        ingress = new SpringAuditIngress<>(channel, Pending.class);
        backupService.startRecovery(statistics::addRecovered);
        writerTask = writer.submit(this::writeBackup);
    }

    public PollingConsumer ingressConsumer() {
        return ingress.consumer(this::dispatch, config.getIngressPollInterval());
    }

    @Override
    public CompletionStage<Void> audit(AuditEvent event) {
        Objects.requireNonNull(event);
        Pending entry;
        try {
            AuditMessage message = auditMessageMapper.toMessage(event);
            entry = new Pending(message.getId(), toPayload(message), new CompletableFuture<>());
        } catch (JsonProcessingException | RuntimeException e) {
            statistics.increment(REJECTED);
            return CompletableFuture.failedStage(e);
        }
        synchronized (admission) {
            if (!accepting || pending.size() >= config.getCapacity()) {
                statistics.increment(REJECTED);
                return CompletableFuture.failedStage(new RejectedExecutionException(
                        accepting ? "Audit capacity exhausted" : "Audit service is stopping"));
            }
            pending.add(entry);
            if (!ingress.offer(entry)) {
                pending.remove(entry);
                statistics.increment(REJECTED);
                return CompletableFuture.failedStage(new RejectedExecutionException("Audit ingress is full"));
            }
        }
        return entry.receipt().minimalCompletionStage();
    }

    private JsonNode toPayload(AuditMessage message) throws JsonProcessingException {
        JsonNode payload = objectMapper.valueToTree(message);
        if (objectMapper.writeValueAsBytes(payload).length > MAX_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Audit message exceeds 64 KiB");
        }
        return payload;
    }

    @Override
    public AuditStats stats() {
        synchronized (admission) {
            return statistics.snapshot(pending.size(), publisher.inFlight());
        }
    }

    private void dispatch(Pending entry) {
        if (!accepting) {
            return;
        }
        int ingressFlushThreshold = config.getIngressFlushThreshold();
        // The dispatcher already removed the first entry from this snapshot.
        if (ingressFlushThreshold > 0 && ingress.size() >= ingressFlushThreshold - 1) {
            var queued = ingress.drain();
            backup.add(entry);
            backup.addAll(queued);
            return;
        }
        sendToKafka(entry);
    }

    private void sendToKafka(Pending entry) {
        if (!accepting) {
            return;
        }
        try {
            var send = backupService.sendToAudit(entry.id(), entry.payload(), LIVE);
            if (send.isEmpty()) {
                backup.add(entry);
                return;
            }
            send.get().whenComplete((ignored, error) -> {
                if (error == null) {
                    acknowledge(entry, KAFKA_ACKNOWLEDGED);
                } else {
                    failToBackup(entry);
                }
            });
        } catch (RuntimeException e) {
            failToBackup(entry);
        }
    }

    private void failToBackup(Pending entry) {
        statistics.increment(KAFKA_FAILURES);
        // The shutdown snapshot already owns every pending event once flushing begins.
        if (!flushing) {
            backup.add(entry);
        }
    }

    private void writeBackup() {
        long backoff = 100;
        try {
            while (!flushing) {
                Pending first = backup.poll(50, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                var batch = new ArrayList<Pending>();
                batch.add(first);
                backup.drainTo(batch, config.getBatchSize() - 1);
                if (persist(batch)) {
                    backoff = 100;
                } else if (accepting) {
                    // Retry at a bounded backoff while the storage is unavailable.
                    //noinspection BusyWait
                    Thread.sleep(backoff);
                    backoff = Math.min(1_000, backoff * 2);
                    if (!accepting) {
                        continue;
                    }
                    // A recovered Kafka can drain this batch without checking ingress pressure again.
                    batch.forEach(this::sendToKafka);
                }
            }
            flushPending();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void flushPending() throws InterruptedException {
        while (System.nanoTime() - flushDeadline < 0) {
            List<Pending> batch;
            synchronized (admission) {
                batch = pending.stream().limit(config.getBatchSize()).toList();
            }
            if (batch.isEmpty()) {
                return;
            }
            if (!persist(batch)) {
                // Pause between storage retries within the shutdown deadline.
                //noinspection BusyWait
                Thread.sleep(100);
            }
        }
    }

    private boolean persist(List<Pending> batch) throws InterruptedException {
        var messages = new LinkedHashMap<UUID, JsonNode>();
        for (Pending entry : batch) {
            messages.putIfAbsent(entry.id(), entry.payload());
        }
        Map<UUID, CompletableFuture<Void>> results;
        try {
            results = backupService.saveFailed(messages);
        } catch (RuntimeException e) {
            if (kafkaBackup) {
                batch.forEach(entry -> failKafkaBackup(entry, e));
                return true;
            }
            statistics.increment(DATABASE_FAILURES);
            log.debug("Audit backup write failed: {}", e.getClass().getSimpleName());
            return false;
        }
        if (kafkaBackup) {
            awaitKafkaBackup(batch, results);
        } else {
            statistics.increment(DATABASE_BATCHES);
            batch.forEach(entry -> acknowledge(entry, DATABASE_ACCEPTED));
        }
        return true;
    }

    private void awaitKafkaBackup(List<Pending> batch, Map<UUID, CompletableFuture<Void>> results)
            throws InterruptedException {
        var writes = batch.stream().map(entry -> results.get(entry.id()).handle((ignored, error) -> {
            if (error == null) {
                acknowledge(entry, BACKUP_KAFKA_ACCEPTED);
            } else {
                failKafkaBackup(entry, error);
            }
            return null;
        })).toArray(CompletableFuture<?>[]::new);
        try {
            CompletableFuture.allOf(writes).get();
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not complete the Kafka backup results", e.getCause());
        }
    }

    private void failKafkaBackup(Pending entry, Throwable error) {
        synchronized (admission) {
            if (pending.remove(entry)) {
                statistics.increment(BACKUP_KAFKA_FAILURES);
                Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
                var failure = new IllegalStateException("Audit message could not be saved to backup Kafka: " + entry.id(), cause);
                log.error("{} ({})", failure.getMessage(), cause.getClass().getSimpleName());
                completions.execute(() -> entry.receipt().completeExceptionally(failure));
            }
        }
    }

    private void acknowledge(Pending entry, AuditCounter counter) {
        synchronized (admission) {
            if (pending.remove(entry)) {
                statistics.increment(counter);
                // Client continuations run separately from Kafka callbacks and the backup writer.
                completions.execute(() -> entry.receipt().complete(null));
            }
        }
    }

    @Override
    @PreDestroy
    public synchronized void close() {
        synchronized (admission) {
            if (!accepting) {
                return;
            }
            accepting = false;
        }

        long now = System.nanoTime();
        long budget = config.getShutdownTimeout().toNanos();
        long deadline = now + budget;
        long waitForKafka = now + Math.min(Duration.ofSeconds(5).toNanos(), budget / 5);
        flushDeadline = deadline - Math.min(Duration.ofSeconds(2).toNanos(), budget / 10);
        boolean interrupted = false;
        try {
            backupService.stopRecovery();
            ingress.clear();
            while (publisher.inFlight() > 0 && System.nanoTime() - waitForKafka < 0) {
                // In-flight sends may finish asynchronously during the shutdown grace period.
                //noinspection BusyWait
                Thread.sleep(10);
            }
        } catch (InterruptedException e) {
            interrupted = true;
        } finally {
            flushing = true;
            interrupted |= awaitWriter();
            try {
                publisher.close(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
            } finally {
                try {
                    backupService.awaitRecovery(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())));
                } catch (InterruptedException e) {
                    interrupted = true;
                }
                failUnconfirmed();
                completions.shutdown();
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private boolean awaitWriter() {
        boolean interrupted = false;
        while (System.nanoTime() - flushDeadline < 0) {
            try {
                writerTask.get(Math.max(0, flushDeadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            } catch (TimeoutException e) {
                break;
            } catch (ExecutionException e) {
                log.error("Audit backup writer failed during shutdown", e.getCause());
                break;
            }
        }
        writer.shutdownNow();
        return interrupted;
    }

    private void failUnconfirmed() {
        synchronized (admission) {
            for (Pending entry : pending) {
                completions.execute(() -> entry.receipt().completeExceptionally(
                        new TimeoutException("No durable audit acknowledgment before shutdown: " + entry.id())));
            }
            if (!pending.isEmpty()) {
                log.warn("Stopped with {} unconfirmed audit events", pending.size());
            }
            pending.clear();
            backup.clear();
        }
    }

    private record Pending(UUID id, JsonNode payload, CompletableFuture<Void> receipt) {
    }
}
