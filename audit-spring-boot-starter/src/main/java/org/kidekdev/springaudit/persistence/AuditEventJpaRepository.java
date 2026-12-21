package org.kidekdev.springaudit.persistence;

import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import org.kidekdev.springaudit.config.ConditionOnAuditEnabled;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

import static org.hibernate.jpa.HibernateHints.HINT_FOLLOW_ON_LOCKING;
import static org.hibernate.jpa.SpecHints.HINT_SPEC_LOCK_TIMEOUT;

@ConditionOnAuditEnabled
public interface AuditEventJpaRepository extends Repository<AuditEventEntity, UUID> {
    List<AuditEventEntity> saveAll(Iterable<AuditEventEntity> entities);

    void delete(AuditEventEntity entity);

    @Query("select event.id from AuditEventEntity event where event.id in :ids")
    List<UUID> findExistingIds(@Param("ids") Collection<UUID> ids);

    @Query("select instant")
    Instant databaseTime();

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints({
            // Hibernate interprets this timeout as SKIP LOCKED.
            @QueryHint(name = HINT_SPEC_LOCK_TIMEOUT, value = "-2"),
            @QueryHint(name = HINT_FOLLOW_ON_LOCKING, value = "false")
    })
    List<AuditEventEntity> findByEligibleAtLessThanEqualOrderByEligibleAtAscIdAsc(Instant now, Limit limit);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = HINT_FOLLOW_ON_LOCKING, value = "false"))
    @Query("select event from AuditEventEntity event where event.claimToken = :token and event.id in :ids order by event.id")
    List<AuditEventEntity> findClaimed(@Param("token") UUID token, @Param("ids") Collection<UUID> ids);
}
