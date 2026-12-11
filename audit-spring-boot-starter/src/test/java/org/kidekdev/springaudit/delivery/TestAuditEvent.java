package org.kidekdev.springaudit.delivery;

import org.kidekdev.springaudit.api.AuditEvent;

import java.time.Instant;
import java.util.UUID;

final class TestAuditEvent extends AuditEvent {
    TestAuditEvent() {
        super(UUID.randomUUID(), Instant.now(), "test", new byte[]{1});
    }
}
