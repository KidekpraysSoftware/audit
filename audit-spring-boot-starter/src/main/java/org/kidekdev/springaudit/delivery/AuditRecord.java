package org.kidekdev.springaudit.delivery;

import org.kidekdev.springaudit.api.AuditEvent;
import java.time.Instant;
import java.util.UUID;

public record AuditRecord(UUID id, Instant occurredAt, String type, byte[] payload) {
    static AuditRecord from(AuditEvent event) {
        return new AuditRecord(event.id(), event.getOccurredAt(), event.getType(), event.payload());
    }
}
