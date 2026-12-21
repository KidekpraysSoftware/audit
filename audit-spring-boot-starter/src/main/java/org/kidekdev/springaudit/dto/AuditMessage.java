package org.kidekdev.springaudit.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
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
    @JsonProperty("occurredAt")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private final Instant occurredAt;
    @JsonProperty("type")
    private final String type;
    @JsonProperty("params")
    private final Map<String, String> params;

    public AuditMessage(UUID id, Instant occurredAt, String type, Map<String, String> params) {
        this.id = Objects.requireNonNull(id);
        this.occurredAt = Objects.requireNonNull(occurredAt);
        this.type = Objects.requireNonNull(type);
        this.params = Map.copyOf(params);
    }
}
