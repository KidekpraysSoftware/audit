package org.kidekdev.springaudit.dto;

import lombok.Getter;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

public abstract class AuditEvent {
    private static final Pattern TYPE = Pattern.compile("[A-Za-z0-9._-]{1,120}");
    private static final Instant EARLIEST = Instant.parse("0001-01-01T00:00:00Z");
    private static final Instant LATEST_EXCLUSIVE = Instant.parse("+10000-01-01T00:00:00Z");

    private final UUID id;
    @Getter
    private final Instant occurredAt;
    @Getter
    private final String type;

    protected AuditEvent(UUID id, Instant occurredAt, String type) {
        this.id = Objects.requireNonNull(id);
        this.occurredAt = Objects.requireNonNull(occurredAt).truncatedTo(ChronoUnit.MICROS);
        this.type = Objects.requireNonNull(type);
        if (!TYPE.matcher(type).matches()
                || this.occurredAt.isBefore(EARLIEST) || !this.occurredAt.isBefore(LATEST_EXCLUSIVE)) {
            throw new IllegalArgumentException("Invalid audit type or timestamp");
        }
    }

    public final UUID id() {
        return id;
    }

    /** Returns the event-specific parameters, or an empty map if the event has none. */
    public abstract Map<String, String> toParams();
}
