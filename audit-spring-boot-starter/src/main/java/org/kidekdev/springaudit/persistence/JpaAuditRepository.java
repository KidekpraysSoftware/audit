package org.kidekdev.springaudit.persistence;

import org.kidekdev.springaudit.delivery.AuditRepository;
import org.kidekdev.springaudit.delivery.Claim;
import org.kidekdev.springaudit.delivery.Delivery;
import org.kidekdev.springaudit.delivery.SerializedAuditMessage;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Limit;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

public final class JpaAuditRepository implements AuditRepository {
    private final AuditEventJpaRepository events;
    private final TransactionTemplate transactions;
    private final AuditEntityMapper mapper;

    public JpaAuditRepository(AuditEventJpaRepository events, PlatformTransactionManager transactionManager,
                              AuditEntityMapper mapper) {
        this.events = events;
        this.mapper = mapper;
        transactions = new TransactionTemplate(transactionManager);
        transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @Override
    public void saveBatch(List<SerializedAuditMessage> batch) {
        if (batch.isEmpty()) {
            return;
        }
        // Acquire uniqueness checks in the same order when two pods retry overlapping batches.
        var candidates = new TreeMap<UUID, SerializedAuditMessage>();
        for (SerializedAuditMessage message : batch) {
            candidates.putIfAbsent(message.id(), message);
        }
        try {
            persistMissing(candidates);
        } catch (DataIntegrityViolationException e) {
            if (!(NestedExceptionUtils.getMostSpecificCause(e) instanceof SQLException sql)
                    || !"23505".equals(sql.getSQLState())) {
                throw e;
            }
            // A concurrent insert can win between the read and flush. Use a fresh transaction.
            persistMissing(candidates);
        }
    }

    private void persistMissing(Map<UUID, SerializedAuditMessage> candidates) {
        transactions.executeWithoutResult(status -> {
            var existing = new HashSet<>(events.findExistingIds(candidates.keySet()));
            if (existing.size() == candidates.size()) {
                return;
            }
            Instant now = events.databaseTime();
            events.saveAll(candidates.values().stream()
                    .filter(message -> !existing.contains(message.id()))
                    .map(message -> mapper.toEntity(message, now))
                    .toList());
        });
    }

    @Override
    public Claim claim(int limit, Duration lease) {
        return transactions.execute(status -> {
            Instant now = events.databaseTime();
            UUID token = UUID.randomUUID();
            var rows = events.findByEligibleAtLessThanEqualOrderByEligibleAtAscIdAsc(now, Limit.of(limit));
            Instant deadline = now.plus(lease);
            for (AuditEventEntity row : rows) {
                row.claim(token, deadline);
            }
            return new Claim(token, rows.stream().map(mapper::toMessage).toList());
        });
    }

    @Override
    public int finish(UUID token, Map<UUID, Delivery> outcomes) {
        if (outcomes.isEmpty()) {
            return 0;
        }
        return transactions.execute(status -> {
            var rows = events.findClaimed(token, outcomes.keySet());
            Instant now = events.databaseTime();
            int acknowledged = 0;
            for (AuditEventEntity row : rows) {
                Delivery result = outcomes.get(row.getId());
                if (result == Delivery.ACKNOWLEDGED) {
                    events.delete(row);
                    acknowledged++;
                } else {
                    row.retryAt(now, result == Delivery.FAILED);
                }
            }
            return acknowledged;
        });
    }
}
