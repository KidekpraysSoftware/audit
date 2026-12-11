package org.kidekdev.springaudit.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Getter
public final class AuditMessage {
    @JsonProperty("id")
    private final UUID id;
    @JsonProperty("serviceName")
    private final String serviceName;
    @JsonProperty("occurredAt")
    private final Instant occurredAt;
    @JsonProperty("type")
    private final String type;
    @JsonProperty("params")
    private final Map<String, String> params;

    public AuditMessage(UUID id, String serviceName, Instant occurredAt, String type, Map<String, String> params) {
        this.id = Objects.requireNonNull(id);
        this.serviceName = Objects.requireNonNull(serviceName);
        this.occurredAt = Objects.requireNonNull(occurredAt);
        this.type = Objects.requireNonNull(type);
        this.params = Map.copyOf(params);
    }
}
