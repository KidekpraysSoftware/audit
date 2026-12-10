package org.kidekdev.springaudit.api;

import java.util.concurrent.CompletionStage;

public interface AuditService {
    /**
     * Enqueues the immutable event. The receipt completes after a Kafka ACK or a PostgreSQL commit.
     * Retry an unconfirmed event using its original UUID.
     */
    CompletionStage<Void> audit(AuditEvent event);

    AuditStats stats();
}
