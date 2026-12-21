package org.kidekdev.springaudit.service;

import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.dto.AuditStats;

import java.util.concurrent.CompletionStage;

public interface AuditService {
    /**
     * Enqueues the immutable event. The receipt completes after a Kafka ACK or a PostgreSQL commit.
     * Retry an unconfirmed event using its original UUID.
     */
    CompletionStage<Void> audit(AuditEvent event);

    AuditStats stats();
}
