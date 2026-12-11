package org.kidekdev.springaudit.delivery;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

final class ControlledPublisher implements AuditPublisher {
    final CompletableFuture<Void> result = new CompletableFuture<>();
    final CountDownLatch sent = new CountDownLatch(1);
    final AtomicInteger sends = new AtomicInteger();
    private final Runnable beforeSend;

    ControlledPublisher() {
        this(() -> {});
    }

    ControlledPublisher(Runnable beforeSend) {
        this.beforeSend = beforeSend;
    }

    @Override
    public Optional<CompletionStage<Void>> send(SerializedAuditMessage message, Lane lane) {
        beforeSend.run();
        sends.incrementAndGet();
        sent.countDown();
        return Optional.of(result);
    }

    @Override
    public int remaining(Lane lane) {
        return 0;
    }

    @Override
    public int inFlight() {
        return sends.get() > 0 && !result.isDone() ? 1 : 0;
    }

    @Override
    public void close(Duration timeout) {
    }
}
