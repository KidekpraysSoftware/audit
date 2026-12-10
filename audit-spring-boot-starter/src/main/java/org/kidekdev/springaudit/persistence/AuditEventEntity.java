package org.kidekdev.springaudit.persistence;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Entity
@Getter
@Builder
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PACKAGE)
@Table(name = "audit_event", indexes = @Index(name = "audit_event_eligible_idx", columnList = "eligible_at,id"))
public class AuditEventEntity {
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
