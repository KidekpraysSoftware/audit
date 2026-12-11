package org.kidekdev.springaudit.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.domain.Persistable;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@Table(name = "audit_event", indexes = @Index(name = "audit_event_eligible_idx", columnList = "eligible_at,id"))
public class AuditEventEntity implements Persistable<UUID> {
    @Id
    private UUID id;

    @Column(name = "occurred_at", nullable = false, updatable = false)
    private Instant occurredAt;

    @Column(nullable = false, length = 120, updatable = false)
    private String type;

    @Column(nullable = false, length = 65536, updatable = false)
    private byte[] payload;

    @Column(name = "queued_at", nullable = false, updatable = false)
    private Instant queuedAt;

    // In a claimed row this is the lease deadline. Otherwise it is the next retry time.
    @Column(name = "eligible_at", nullable = false)
    private Instant eligibleAt;

    @Column(name = "claim_token")
    private UUID claimToken;

    @Column(nullable = false)
    private int failures;

    @Transient
    @Getter(AccessLevel.NONE)
    private boolean persisted;

    @Builder
    AuditEventEntity(UUID id, Instant occurredAt, String type, byte[] payload, Instant queuedAt) {
        this.id = id;
        this.occurredAt = occurredAt;
        this.type = type;
        this.payload = payload;
        this.queuedAt = queuedAt;
        this.eligibleAt = queuedAt;
    }

    @Override
    public boolean isNew() {
        return !persisted;
    }

    @PostLoad
    @PostPersist
    private void markPersisted() {
        persisted = true;
    }

    void claim(UUID token, Instant deadline) {
        claimToken = token;
        eligibleAt = deadline;
    }

    void retryAt(Instant now, boolean attempted) {
        claimToken = null;
        if (attempted) {
            failures = Math.min(failures + 1, 6);
        }
        long delay = attempted ? Math.min(30, 1L << (failures - 1)) * 1000 : 250;
        eligibleAt = now.plusMillis(delay + ThreadLocalRandom.current().nextLong(250));
    }
}
