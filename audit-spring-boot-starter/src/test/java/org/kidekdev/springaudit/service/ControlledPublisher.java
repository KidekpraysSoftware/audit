package org.kidekdev.springaudit.service;

import com.fasterxml.jackson.databind.JsonNode;
import org.kidekdev.springaudit.enums.Lane;
import org.kidekdev.springaudit.kafka.AuditPublisher;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

final class ControlledPublisher implements AuditPublisher {
    final CompletableFuture<Void> result = new CompletableFuture<>();
    final AtomicInteger sends = new AtomicInteger();
    private final Runnable beforeSend;

    ControlledPublisher(Runnable beforeSend) {
        this.beforeSend = beforeSend;
    }

    @Override
    public Optional<CompletionStage<Void>> send(UUID id, JsonNode payload, Lane lane) {
        beforeSend.run();
        sends.incrementAndGet();
        return Optional.of(result);
    }

    @Override
    public int inFlight() {
        return sends.get() > 0 && !result.isDone() ? 1 : 0;
    }

    @Override
    public void close(Duration timeout) {
    }
}
