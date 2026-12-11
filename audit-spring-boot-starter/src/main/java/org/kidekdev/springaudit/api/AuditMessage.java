package org.kidekdev.springaudit.api;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

public interface AuditMessage {
    @JsonProperty("id")
    UUID id();

    @JsonProperty("serviceName")
    String serviceName();

    @JsonProperty("occurredAt")
    Instant occurredAt();

    @JsonProperty("type")
    String type();
}
