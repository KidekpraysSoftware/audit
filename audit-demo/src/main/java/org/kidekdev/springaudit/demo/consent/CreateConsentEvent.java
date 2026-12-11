package org.kidekdev.springaudit.demo.consent;

import org.kidekdev.springaudit.api.AuditEvent;
import org.kidekdev.springaudit.api.AuditMessage;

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
    public AuditMessage toMessage(String serviceName) {
        return new AuditMessage(id(), serviceName, getOccurredAt(), getType(), Map.of("consentId", consentId.toString()));
    }
}
