package org.kidekdev.springaudit.persistence;

import org.kidekdev.springaudit.delivery.AuditRecord;
import org.kidekdev.springaudit.delivery.AuditRepository;
import org.kidekdev.springaudit.config.AuditProperties;
import org.hibernate.cfg.Configuration;
import javax.sql.DataSource;
import org.hibernate.LockMode;
import org.hibernate.LockOptions;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.exception.ConstraintViolationException;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

public final class HibernateAuditRepository implements AuditRepository, AutoCloseable {
    private final SessionFactory sessions;

    private final AuditEntityMapper mapper;

    public HibernateAuditRepository(DataSource dataSource, AuditProperties settings, AuditEntityMapper mapper) {
        var config = new Configuration().addAnnotatedClass(AuditEventEntity.class)
                .setProperty("hibernate.default_schema", settings.getDatabaseSchema())
                .setProperty("hibernate.hbm2ddl.auto", settings.getSchemaAction())
                .setProperty("hibernate.jdbc.batch_size", Integer.toString(settings.getJdbcBatchSize()))
                .setProperty("hibernate.order_inserts", "true")
                .setProperty("hibernate.order_updates", "true");
        config.getProperties().put("hibernate.connection.datasource", dataSource);
        sessions = config.buildSessionFactory();
        this.mapper = mapper;
    }

    @Override
    public void close() {
        sessions.close();
    }

    @Override
    public void saveBatch(List<AuditRecord> events) {
        if (events.isEmpty()) {
            return;
        }
        // Acquire uniqueness checks in the same order when two pods retry overlapping batches.
        var candidates = new TreeMap<UUID, AuditRecord>();
        for (AuditRecord event : events) {
            candidates.putIfAbsent(event.id(), event);
        }
        try {
            persistMissing(candidates);
        } catch (ConstraintViolationException e) {
            if (!"23505".equals(e.getSQLState())) {
                throw e;
            }
            // A concurrent insert can win between the read and flush. Use a fresh transaction.
            persistMissing(candidates);
        }
    }

    private void persistMissing(Map<UUID, AuditRecord> candidates) {
        sessions.inTransaction(session -> {
            var existing = new HashSet<>(session.createSelectionQuery(
                            "select id from AuditEventEntity where id in :ids", UUID.class)
                    .setParameterList("ids", candidates.keySet()).getResultList());
            if (existing.size() == candidates.size()) {
                return;
            }
            Instant now = databaseTime(session);
            for (AuditRecord event : candidates.values()) {
                if (!existing.contains(event.id())) {
                    session.persist(mapper.toEntity(event, now));
                }
            }
        });
    }

    @Override
    public Claim claim(int limit, Duration lease) {
        return sessions.fromTransaction(session -> {
            Instant now = databaseTime(session);
            UUID token = UUID.randomUUID();
            List<AuditEventEntity> rows = session.createQuery("""
                            from AuditEventEntity where eligibleAt <= :now order by eligibleAt, id
                            """, AuditEventEntity.class)
                    .setParameter("now", now).setMaxResults(limit)
                    .setLockOptions(new LockOptions(LockMode.UPGRADE_SKIPLOCKED).setFollowOnLocking(false))
                    .getResultList();
            Instant deadline = now.plus(lease);
            for (AuditEventEntity row : rows) {
                row.claim(token, deadline);
            }
            return new Claim(token, rows.stream().map(mapper::toRecord).toList());
        });
    }

    @Override
    public int finish(UUID token, Map<UUID, Delivery> outcomes) {
        if (outcomes.isEmpty()) {
            return 0;
        }
        return sessions.fromTransaction(session -> {
            List<AuditEventEntity> rows = session.createQuery("""
                            from AuditEventEntity where claimToken = :token and id in :ids order by id
                            """, AuditEventEntity.class)
                    .setParameter("token", token).setParameterList("ids", outcomes.keySet())
                    .setLockOptions(new LockOptions(LockMode.PESSIMISTIC_WRITE).setFollowOnLocking(false))
                    .getResultList();
            Instant now = databaseTime(session);
            int acknowledged = 0;
            for (AuditEventEntity row : rows) {
                Delivery result = outcomes.get(row.getId());
                if (result == Delivery.ACKNOWLEDGED) {
                    session.remove(row);
                    acknowledged++;
                } else {
                    row.retryAt(now, result == Delivery.FAILED);
                }
            }
            return acknowledged;
        });
    }

    private static Instant databaseTime(Session session) {
        return session.createSelectionQuery("select instant", Instant.class).getSingleResult();
    }
}
