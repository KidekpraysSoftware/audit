package org.kidekdev.springaudit.demo.consent;

import org.kidekdev.springaudit.api.AuditEvent;

import java.time.Instant;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class CreateConsentEvent extends AuditEvent {
    public CreateConsentEvent(UUID id, Instant occurredAt, UUID consentId) {
        super(id, occurredAt, "consent.created.v1", consentId.toString().getBytes(UTF_8));
    }
}
