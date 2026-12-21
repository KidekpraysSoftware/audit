package org.kidekdev.springaudit.demo.dto;

import org.kidekdev.springaudit.dto.AuditEvent;
import org.kidekdev.springaudit.dto.AuditMessage;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class CreateConsentEvent extends AuditEvent {
    private final UUID consentId;

    public CreateConsentEvent(UUID id, Instant occurredAt, UUID consentId) {
        super(id, occurredAt, "consent.created.v1");
        this.consentId = Objects.requireNonNull(consentId);
    }

    @Override
    public AuditMessage toMessage() {
        return new AuditMessage(id(), getOccurredAt(), getType(), Map.of("consentId", consentId.toString()));
    }
}
