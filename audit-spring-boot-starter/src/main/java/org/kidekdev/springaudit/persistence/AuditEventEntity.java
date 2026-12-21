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

    @Column(nullable = false, updatable = false, columnDefinition = "text")
    private String body;

    @Column(name = "queued_at", nullable = false, updatable = false)
    private Instant queuedAt;

    // This is the lease deadline for a claimed row and the next retry time for a pending row.
    @Column(name = "eligible_at", nullable = false)
    private Instant eligibleAt;

    @Column(name = "claim_token")
    private UUID claimToken;

    @Column(nullable = false)
    private int failures;

    @Transient
    @Getter(AccessLevel.NONE)
    private boolean persisted;

    public AuditEventEntity(UUID id, String body, Instant queuedAt) {
        this.id = id;
        this.body = body;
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
