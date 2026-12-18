package org.kidekdev.springaudit.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import org.kidekdev.springaudit.api.AuditEvent;
import org.kidekdev.springaudit.api.AuditService;
import org.kidekdev.springaudit.api.AuditStats;
import org.kidekdev.springaudit.config.AuditProperties;
import org.kidekdev.springaudit.ingress.SpringAuditIngress;
import org.springframework.integration.channel.QueueChannel;
import org.springframework.integration.endpoint.PollingConsumer;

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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;

import static org.kidekdev.springaudit.delivery.Lane.LIVE;

public final class AuditDelivery implements AuditService, AutoCloseable {
    private static final System.Logger LOG = System.getLogger(AuditDelivery.class.getName());
    private static final int MAX_MESSAGE_BYTES = 64 * 1024;

    private final AuditProperties config;
    private final AuditBackupService backupService;
    private final AuditPublisher publisher;
    private final boolean kafkaBackup;
    private final ObjectMapper json;
    private final String serviceName;
    private final SpringAuditIngress<Pending> ingress;
    private final ArrayBlockingQueue<Pending> backup;
    private final Future<?> writerTask;
    private final ExecutorService writer = Executors.newSingleThreadExecutor(
            Thread.ofPlatform().daemon().name("audit-backup-writer").factory());
    private final ExecutorService completions = Executors.newVirtualThreadPerTaskExecutor();
    private final Object admission = new Object();
    private final Set<Pending> pending = new HashSet<>();
    private final LongAdder kafkaAcknowledged = new LongAdder();
    private final LongAdder databaseAccepted = new LongAdder();
    private final LongAdder rejected = new LongAdder();
    private final LongAdder kafkaFailures = new LongAdder();
    private final LongAdder databaseFailures = new LongAdder();
    private final LongAdder databaseBatches = new LongAdder();
    private final LongAdder backupKafkaAccepted = new LongAdder();
    private final LongAdder backupKafkaFailures = new LongAdder();
    private final LongAdder recovered = new LongAdder();
    private volatile boolean accepting = true;
    private volatile boolean flushing;
    private volatile long flushDeadline;

    public AuditDelivery(AuditProperties config, AuditRepository repository, AuditPublisher publisher,
                         QueueChannel channel, ObjectMapper json, String serviceName) {
        this(config, new DatabaseAuditBackupService(repository, publisher, json, config.getLease()),
                publisher, channel, json, serviceName);
    }

    public AuditDelivery(AuditProperties config, AuditBackupService backupService, AuditPublisher publisher,
                         QueueChannel channel, ObjectMapper json, String serviceName) {
        this.config = config;
        this.backupService = backupService;
        this.publisher = publisher;
        kafkaBackup = config.getBackupMode() == AuditProperties.BackupMode.KAFKA;
        this.json = json;
        this.serviceName = serviceName;
        backup = new ArrayBlockingQueue<>(config.getCapacity());
        ingress = new SpringAuditIngress<>(channel, Pending.class);
        backupService.startRecovery(recovered::add);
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
            entry = new Pending(event.id(), toPayload(event), new CompletableFuture<>());
        } catch (JsonProcessingException | RuntimeException e) {
            rejected.increment();
            return CompletableFuture.failedStage(e);
        }
        synchronized (admission) {
            if (!accepting || pending.size() >= config.getCapacity()) {
                rejected.increment();
                return CompletableFuture.failedStage(new RejectedExecutionException(
                        accepting ? "Audit capacity exhausted" : "Audit service is stopping"));
            }
            pending.add(entry);
            if (!ingress.offer(entry)) {
                pending.remove(entry);
                rejected.increment();
                return CompletableFuture.failedStage(new RejectedExecutionException("Audit ingress is full"));
            }
        }
        return entry.receipt().minimalCompletionStage();
    }

    private JsonNode toPayload(AuditEvent event) throws JsonProcessingException {
        var message = event.toMessage(serviceName);
        if (!event.id().equals(message.getId())) {
            throw new IllegalArgumentException("Audit message must use the event UUID");
        }
        JsonNode payload = json.valueToTree(message);
        if (json.writeValueAsBytes(payload).length > MAX_MESSAGE_BYTES) {
            throw new IllegalArgumentException("Audit message exceeds 64 KiB");
        }
        return payload;
    }

    @Override
    public AuditStats stats() {
        synchronized (admission) {
            return new AuditStats(kafkaAcknowledged.sum(), databaseAccepted.sum(), rejected.sum(),
                    kafkaFailures.sum(), databaseFailures.sum(), databaseBatches.sum(), recovered.sum(),
                    pending.size(), publisher.inFlight(), backupKafkaAccepted.sum(), backupKafkaFailures.sum());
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
                    acknowledge(entry, kafkaAcknowledged);
                } else {
                    failToBackup(entry);
                }
            });
        } catch (RuntimeException e) {
            failToBackup(entry);
        }
    }

    private void failToBackup(Pending entry) {
        kafkaFailures.increment();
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
            databaseFailures.increment();
            LOG.log(System.Logger.Level.DEBUG, "Audit backup write failed: {0}", e.getClass().getSimpleName());
            return false;
        }
        if (kafkaBackup) {
            awaitKafkaBackup(batch, results);
        } else {
            databaseBatches.increment();
            batch.forEach(entry -> acknowledge(entry, databaseAccepted));
        }
        return true;
    }

    private void awaitKafkaBackup(List<Pending> batch, Map<UUID, CompletableFuture<Void>> results)
            throws InterruptedException {
        var writes = batch.stream().map(entry -> results.get(entry.id()).handle((ignored, error) -> {
            if (error == null) {
                acknowledge(entry, backupKafkaAccepted);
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
                backupKafkaFailures.increment();
                Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
                var failure = new IllegalStateException("Audit message could not be saved to backup Kafka: " + entry.id(), cause);
                LOG.log(System.Logger.Level.ERROR, "{0} ({1})", failure.getMessage(), cause.getClass().getSimpleName());
                completions.execute(() -> entry.receipt().completeExceptionally(failure));
            }
        }
    }

    private void acknowledge(Pending entry, LongAdder counter) {
        synchronized (admission) {
            if (pending.remove(entry)) {
                counter.increment();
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
                LOG.log(System.Logger.Level.ERROR, "Audit backup writer failed during shutdown", e.getCause());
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
                LOG.log(System.Logger.Level.WARNING, "Stopped with {0} unconfirmed audit events", pending.size());
            }
            pending.clear();
            backup.clear();
        }
    }
}
