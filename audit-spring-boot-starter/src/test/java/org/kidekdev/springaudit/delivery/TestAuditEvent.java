package org.kidekdev.springaudit.delivery;

import org.kidekdev.springaudit.api.AuditEvent;
import org.kidekdev.springaudit.api.AuditMessage;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

final class TestAuditEvent extends AuditEvent {
    TestAuditEvent() {
        super(UUID.randomUUID(), Instant.now(), "test");
    }

    @Override
    public AuditMessage toMessage(String serviceName) {
        return new AuditMessage(id(), serviceName, getOccurredAt(), getType(), Map.of());
    }
}
