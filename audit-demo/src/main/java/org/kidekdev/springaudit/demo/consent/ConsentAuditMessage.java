package org.kidekdev.springaudit.demo.consent;

import org.kidekdev.springaudit.api.AuditMessage;

import java.time.Instant;
import java.util.UUID;

record ConsentAuditMessage(UUID id, String serviceName, Instant occurredAt, String type, UUID consentId)
        implements AuditMessage {
}
