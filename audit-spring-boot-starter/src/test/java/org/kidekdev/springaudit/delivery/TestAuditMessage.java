package org.kidekdev.springaudit.delivery;

import org.kidekdev.springaudit.api.AuditMessage;

import java.time.Instant;
import java.util.UUID;

record TestAuditMessage(UUID id, String serviceName, Instant occurredAt, String type) implements AuditMessage {
}
