package org.kidekdev.springaudit.service;

import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.dto.AuditMessage;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

final class TestAuditEvent extends AuditEvent {
    TestAuditEvent() {
        super(UUID.randomUUID(), Instant.now(), "test");
    }

    @Override
    public AuditMessage toMessage() {
        return new AuditMessage(id(), getOccurredAt(), getType(), Map.of());
    }
}
